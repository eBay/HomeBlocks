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

// CRAFT volume creation (SDSTOR-22894) across a multi-member RAFT group: one process per member. Replica 0 starts the
// others (re-executing this binary with --replica_num) and receives every create; the processes share nothing but a
// shared-memory barrier, and each one checks its own HomeBlocks. Every member must end up with the volume, keep it
// across a restart of the whole group, and lose it again when a create fails after the followers applied it; a member
// left without a replica must not take the group down, and one behind the RAFT log compaction catches up through a
// snapshot. Each test creates its own volume.

#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <thread>
#include <spawn.h>
#include <sys/wait.h>
#include <boost/date_time/posix_time/posix_time_types.hpp>
#include <boost/interprocess/mapped_region.hpp>
#include <boost/interprocess/shared_memory_object.hpp>
#include <boost/interprocess/sync/interprocess_condition.hpp>
#include <boost/interprocess/sync/interprocess_mutex.hpp>
#include <boost/interprocess/sync/scoped_lock.hpp>
#include <gtest/gtest.h>
#include <sisl/options/options.h>
#include <sisl/flip/flip_client.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <homestore/homestore.hpp>
#include <homestore/replication_service.hpp>
#include "hb_internal.hpp"
#include "test_common.hpp"
#include "craft/craft_raft_entries.hpp"
#include "craft/craft_repl_dev.hpp"
#include "craft/craft_snapshot.hpp"
#include "home_blks_config.hpp"
#include <volume/volume.hpp>

extern char** environ;

SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)
SISL_OPTION_GROUP(test_craft_volume_multi_setup,
                  (replica_num, "", "replica_num", "this process's member index; replica 0 starts the others",
                   ::cxxopts::value< uint32_t >()->default_value("0"), "number"),
                  (num_replicas, "", "num_replicas", "members of every group",
                   ::cxxopts::value< uint32_t >()->default_value("3"), "number"),
                  (base_port, "", "base_port", "member i's RAFT port is base_port + i",
                   ::cxxopts::value< uint16_t >()->default_value("47460"), "port"),
                  (shm_name, "", "shm_name", "shared memory of the run, set by replica 0",
                   ::cxxopts::value< std::string >()->default_value(""), "name"),
                  (wait_timeout_sec, "", "wait_timeout_sec", "how long a member waits for the others",
                   ::cxxopts::value< uint32_t >()->default_value("120"), "seconds"));

// `config`: --config_path / --override_config, used to shorten HomeStore's repl dev reaper interval.
SISL_OPTIONS_ENABLE(logging, test_common_setup, test_craft_volume_multi_setup, config)

using namespace homeblocks;
namespace bip = boost::interprocess;

std::unique_ptr< test_common::HBTestHelper > g_helper;

// A barrier over shared memory: every member reaches the same step before any goes on.
class MemberBarrier {
    struct State {
        bip::interprocess_mutex mtx;
        bip::interprocess_condition cv;
        uint32_t arrived{0};
        uint64_t generation{0};
        int64_t value{0};
    };

public:
    MemberBarrier(std::string const& name, bool create) : name_{name}, owner_{create} {
        if (create) {
            bip::shared_memory_object::remove(name.c_str());
            shm_ = bip::shared_memory_object{bip::create_only, name.c_str(), bip::read_write};
            shm_.truncate(sizeof(State));
            region_ = bip::mapped_region{shm_, bip::read_write};
            state_ = new (region_.get_address()) State{};
        } else {
            shm_ = bip::shared_memory_object{bip::open_only, name.c_str(), bip::read_write};
            region_ = bip::mapped_region{shm_, bip::read_write};
            state_ = static_cast< State* >(region_.get_address());
        }
    }
    ~MemberBarrier() {
        if (owner_) { bip::shared_memory_object::remove(name_.c_str()); }
    }

    // False if not every member arrived in time: one of them failed or hung.
    bool sync(uint32_t members, uint32_t timeout_sec) {
        bip::scoped_lock< bip::interprocess_mutex > lk{state_->mtx};
        auto const gen = state_->generation;
        if (++state_->arrived == members) {
            state_->arrived = 0;
            ++state_->generation;
            state_->cv.notify_all();
            return true;
        }
        auto const deadline =
            boost::posix_time::microsec_clock::universal_time() + boost::posix_time::seconds(timeout_sec);
        return state_->cv.timed_wait(lk, deadline, [this, gen] { return state_->generation != gen; });
    }

    // A value one member hands the others: they read it after the next sync.
    void publish(int64_t v) {
        bip::scoped_lock< bip::interprocess_mutex > lk{state_->mtx};
        state_->value = v;
    }
    int64_t published() {
        bip::scoped_lock< bip::interprocess_mutex > lk{state_->mtx};
        return state_->value;
    }

private:
    std::string name_;
    bool owner_;
    bip::shared_memory_object shm_;
    bip::mapped_region region_;
    State* state_{nullptr};
};

std::unique_ptr< MemberBarrier > g_barrier;

static uint32_t me() { return SISL_OPTIONS["replica_num"].as< uint32_t >(); }
static uint32_t num_members() { return SISL_OPTIONS["num_replicas"].as< uint32_t >(); }
static uint32_t wait_timeout_sec() { return SISL_OPTIONS["wait_timeout_sec"].as< uint32_t >(); }
static uint16_t port_of(uint32_t i) { return SISL_OPTIONS["base_port"].as< uint16_t >() + i; }

// Every process derives the same ids: member i's svc id, and test volume n's, from its name.
static peer_id_t member_id(uint32_t i) {
    return boost::uuids::string_generator()(fmt::format("{:08x}-0000-4000-8000-0000c0ffee00", i + 1));
}
static std::string test_volume_name(uint32_t n) { return fmt::format("craft_multi_{}", n); }
static volume_id_t test_volume_id(uint32_t n) { return craft_volume_id(test_volume_name(n)); }

// An InternalLogin's key: a new session with this token and term, at the watermark the group committed (by default,
// none: a volume no Sync has committed to).
static std::vector< uint8_t > login_key(uint64_t client_token, uint64_t term, int64_t rs_commit_lsn = -1) {
    std::vector< uint8_t > key(sizeof(InternalLoginPayload));
    serialize_internal_login(key.data(), client_token, term, rs_commit_lsn);
    return key;
}
static sisl::blob as_blob(std::vector< uint8_t >& bytes) {
    return sisl::blob{bytes.data(), static_cast< uint32_t >(bytes.size())};
}

class CraftVolumeMultiTest : public ::testing::Test {
protected:
    static bool sync() { return g_barrier->sync(num_members(), wait_timeout_sec()); }

    static shared< home_blocks > hb() { return g_helper->inst(); }

    static volume_info vol_info(uint32_t n) {
        volume_info info{test_volume_id(n), 1024 * 1024 * 1024, 4096, test_volume_name(n)};
        info.repl_mode = replication_mode::CRAFT;
        for (uint32_t i = 0; i < num_members(); ++i) {
            info.members.push_back(member_id(i));
        }
        return info;
    }

    static constexpr uint64_t k_page = 4096;

    // Writes slot dlsn: one page at page `page`, every byte the slot's own.
    static status write_slot(volume_handle const& vol, craft::client_hdr const& hdr, int64_t dlsn, uint64_t page) {
        sisl::io_blob_safe data(k_page, 512);
        std::memset(data.bytes(), 'a' + dlsn % 26, k_page);
        auto const w = homeblocks::detail::sync_get(
            homeblocks::async_write(vol, hdr, dlsn, page * k_page, k_page,
                                    sisl::sg_list{.size = k_page, .iovs = {iovec{data.bytes(), k_page}}}));
        if (!w) return std::unexpected(w.error());
        return ok();
    }

    // Whether page `page` reads back as write_slot() wrote slot dlsn there, at horizon read_lsn.
    static bool reads_back(volume_handle const& vol, craft::client_hdr const& hdr, int64_t read_lsn, int64_t dlsn,
                           uint64_t page) {
        sisl::io_blob_safe dest(k_page, 512);
        auto const r = homeblocks::detail::sync_get(
            homeblocks::async_read(vol, hdr, read_lsn, page * k_page, k_page,
                                   sisl::sg_list{.size = k_page, .iovs = {iovec{dest.bytes(), k_page}}}));
        if (!r) {
            LOGERROR("read of page {} (slot {}) failed: {}", page, dlsn, r.error().message());
            return false;
        }
        return std::all_of(dest.cbytes(), dest.cbytes() + k_page, [dlsn](uint8_t b) { return b == 'a' + dlsn % 26; });
    }

    static shared< homestore::repl_dev > group(volume_id_t const& id) {
        auto rd = homestore::hs()->repl_service().get_repl_dev(id);
        return rd ? rd.value() : nullptr;
    }

    // Polls `pred` until it holds or the wait timeout passes.
    template < typename Pred >
    static bool wait_until(Pred&& pred) {
        auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(wait_timeout_sec());
        while (!pred() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        return pred();
    }

    // Once a delete of the partition committed: this member ends without its group and replica. A member that came
    // back after its peers applied the delete and reaped the group (the reaper runs every second here) holds them for
    // good, as a member down through a delete does: OM's reconciliation purges it, as here.
    static void expect_deleted_here(volume_id_t const& id) {
        auto const leaving = [&id] {
            auto const rd = group(id);
            return rd == nullptr || is_going_away(*rd);
        };
        auto const applied_by = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!leaving() && std::chrono::steady_clock::now() < applied_by) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (!leaving()) {
            auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
            EXPECT_TRUE(purged) << purged.error().message();
        }
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }

    // Resends a delete that timed out until it answers deleted, or not found (deleted already), as OM does.
    static void resend_delete(volume_id_t const& id) {
        status resent;
        EXPECT_TRUE(wait_until([&id, &resent] {
            resent = homeblocks::detail::sync_get(hb()->remove_volume(id));
            return resent || resent.error() == make_error_condition(volume_error::UNKNOWN_VOLUME);
        })) << resent.error().message();
    }

    // Case 8's tests (snapshot interrupted). Batches of 1 MiB (256 pages) in regions of 2 MiB: slot k's page is a
    // dense run through regions 1 and 2, then a few pages far apart, the volume's last one included.
    static constexpr int64_t k_case8_slots = 523;
    static constexpr int64_t k_case8_w = k_case8_slots - 1;
    static uint64_t case8_page_of(int64_t k) {
        constexpr std::array< uint64_t, 3 > sparse{4096, 100000, 262143};
        return k < 520 ? static_cast< uint64_t >(k) : sparse[k - 520];
    }
    // Creates volume `n` and leaves member 2 behind the leader's compaction: it stops, the leader commits session 10
    // and slots 0..k_case8_w that members 0 and 1 hold, and compacts its log on a snapshot of them. Member 2 is
    // still stopped on return, and every member has synced.
    void case8_member_2_behind_the_compaction(uint32_t n) {
        auto const id = test_volume_id(n);
        if (me() == 0) {
            auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(n)));
            ASSERT_TRUE(vol) << vol.error().message();
        }
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr;
        }));
        ASSERT_TRUE(sync());
        if (me() == 2) { g_helper->stop(); }
        ASSERT_TRUE(sync());
        if (me() == 0) {
            auto const rd = group(id);
            ASSERT_TRUE(rd->is_leader());
            auto const proposer = make_homestore_raft_proposer(rd, member_id(0));
            CraftEntryHeader hdr{CraftEntryType::InternalLogin};
            auto login = login_key(10 /* client_token */, 10 /* term */);
            auto const st = homeblocks::detail::sync_get(
                proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)}, as_blob(login)));
            ASSERT_TRUE(st) << st.error().message();
        }
        ASSERT_TRUE(sync());
        craft::client_hdr const hdr10{10 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
        if (me() != 2) {
            auto vol = hb()->get_volume(id);
            ASSERT_TRUE(vol);
            ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 10; }));
            for (int64_t k = 0; k < k_case8_slots; ++k) {
                auto const w = write_slot(*vol, hdr10, k, case8_page_of(k));
                ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
            }
        }
        ASSERT_TRUE(sync());
        if (me() == 0) {
            auto vol = hb()->get_volume(id);
            ASSERT_TRUE(vol);
            auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr10, k_case8_w));
            ASSERT_TRUE(res) << res.error().message();
            EXPECT_EQ(res->resolved_upto, k_case8_w);
            auto const rd = group(id);
            rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
            g_barrier->publish(rd->get_last_commit_lsn());
        }
        ASSERT_TRUE(sync());
    }
    // On member 2, once its install is done: the group's session and every slot, from the snapshot.
    static void case8_expect_installed(volume_id_t const& id) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const dev = (*vol)->craft_dev();
        ASSERT_NE(dev, nullptr);
        EXPECT_TRUE(wait_until([dev] { return !dev->snapshot_installing() && dev->commit_lsn() == k_case8_w; }))
            << "commit_lsn " << dev->commit_lsn();
        EXPECT_EQ(dev->term(), 10u);
        craft::client_hdr const hdr{10 /* term */, k_case8_w /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k < k_case8_slots; ++k) {
            EXPECT_TRUE(reads_back(*vol, hdr, k_case8_w, k, case8_page_of(k)))
                << "slot " << k << " at page " << case8_page_of(k);
        }
    }
};

TEST_F(CraftVolumeMultiTest, CreateReachesEveryMember) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(1);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(1)));
        ASSERT_TRUE(vol) << vol.error().message();
        EXPECT_NE((*vol)->craft_dev(), nullptr);
    }

    // Every member creates its replica as it applies CreateVolume; the receiver does not wait for them.
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    auto rd = group(id);
    ASSERT_NE(rd, nullptr);
    EXPECT_EQ(rd->get_replication_quorum().size(), num_members());
    // The replica starts at the RAFT term of the CreateVolume that made it, not at 0 (which any responder accepts),
    // before the group commits anything else.
    // Waited for: the listener records it just after the create publishes the device.
    EXPECT_TRUE(wait_until([&id] { return (*hb()->get_volume(id))->craft_dev()->raft_term() >= 1u; }));
    // A follower's apply is in flight, as a create is, only until it has published the replica: a create retried
    // there then hands that replica back, its members named in any order.
    if (me() != 0) {
        EXPECT_TRUE(wait_until([&id] {
            auto retried = vol_info(1);
            std::reverse(retried.members.begin(), retried.members.end());
            auto const again = homeblocks::detail::sync_get(hb()->create_volume(std::move(retried)));
            auto const vol = hb()->get_volume(id);
            return again && vol && *again == *vol;
        }));
    }
    ASSERT_TRUE(sync());
}

TEST_F(CraftVolumeMultiTest, VolumeSurvivesRestartOfEveryMember) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(4);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(4)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync()); // every member has its replica before any restarts

    g_helper->restart();
    ASSERT_TRUE(sync()); // every member is back before anyone checks

    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    EXPECT_NE((*vol)->craft_dev(), nullptr);
    // The group is whole again: its rejoined members elected a leader.
    ASSERT_TRUE(wait_until([&id] {
        auto rd = group(id);
        return rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());
}

#ifdef _PRERELEASE
TEST_F(CraftVolumeMultiTest, FailedCreateLeavesNoReplica) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(2);
    if (me() == 0) {
        // The receiver's own apply fails while the followers' succeed: the rollback destroys the group, and every
        // follower removes the replica it created.
        g_helper->set_flip_point("craft_create_volume_apply_error", 1);
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(2)));
        g_helper->remove_flip("craft_create_volume_apply_error");
        ASSERT_FALSE(vol);
    }
    ASSERT_TRUE(sync());

    ASSERT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}

// A follower's own apply fails, so the group lives on without a replica there. A create sent to that follower leaves
// the group alone: it neither proposes into nor destroys it, and the other members keep their replicas. The follower
// reports the group, also after it restarts, and when elected leader it hands leadership to another member.
TEST_F(CraftVolumeMultiTest, CreateOnMemberWithoutReplicaKeepsTheGroup) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(3);
    auto const without_replica = g_helper->groups_without_replica();
    if (me() == 1) { g_helper->set_flip_point("craft_create_volume_apply_error", 1); }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(3)));
        ASSERT_TRUE(vol) << vol.error().message();
        // At least CreateVolume's LSN, appended before it committed. Not the commit LSN: the create returns from the
        // apply, before HomeStore advances that.
        g_barrier->publish(group(id)->get_last_append_lsn());
    }
    ASSERT_TRUE(wait_until([&id] { return group(id) != nullptr; }));
    if (me() != 1) {
        ASSERT_TRUE(wait_until([&id] { return hb()->get_volume(id).has_value(); }));
    }
    ASSERT_TRUE(sync());

    // Member 1 has applied CreateVolume, and failed to, once it committed up to that LSN: HomeStore advances the commit
    // LSN after the apply.
    if (me() == 1) {
        auto const created_at = g_barrier->published();
        ASSERT_TRUE(wait_until([&id, created_at] {
            auto const rd = group(id);
            return rd != nullptr && rd->get_last_commit_lsn() >= created_at;
        }));
        ASSERT_FALSE(hb()->get_volume(id));
        auto retry = homeblocks::detail::sync_get(hb()->create_volume(vol_info(3)));
        ASSERT_FALSE(retry);
        EXPECT_EQ(retry.error(), std::errc::operation_in_progress);
    }
    ASSERT_TRUE(sync());

    EXPECT_NE(group(id), nullptr);
    if (me() != 1) { EXPECT_TRUE(hb()->get_volume(id)); }
    if (me() == 1) { g_helper->remove_flip("craft_create_volume_apply_error"); }
    EXPECT_EQ(g_helper->groups_without_replica(), without_replica + (me() == 1 ? 1 : 0));
    ASSERT_TRUE(sync());

    // Member 1 restarts, after a checkpoint: a CreateVolume committed after the last one would be committed again
    // after the restart, rather than replayed, and create the replica.
    if (me() == 1) {
        ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->cp_mgr().trigger_cp_flush(true /* force */)));
        g_helper->restart();
        EXPECT_FALSE(hb()->get_volume(id));
        EXPECT_NE(group(id), nullptr);
        EXPECT_EQ(g_helper->groups_without_replica(), without_replica + 1);
    }
    ASSERT_TRUE(sync());

    // Made leader, member 1 hands leadership off at once, so become_leader() may well time out. It also fails until
    // member 1, just restarted, knows the leader: asked again until the hand-off shows.
    if (me() == 1) {
        auto const handed_off = g_helper->leaderships_handed_off();
        EXPECT_TRUE(wait_until([&id, handed_off] {
            if (g_helper->leaderships_handed_off() > handed_off) { return true; }
            if (auto const rd = group(id); rd && !rd->get_leader_id().is_nil()) {
                (void)homeblocks::detail::sync_get(rd->become_leader());
            }
            return g_helper->leaderships_handed_off() > handed_off;
        }));
    }
    EXPECT_TRUE(wait_until([&id] {
        auto const leader = group(id)->get_leader_id();
        return !leader.is_nil() && leader != member_id(1);
    }));
    ASSERT_TRUE(sync());

    // Made leader again within its hand-off backoff, member 1 keeps leadership: two members without a replica would
    // otherwise hand it to each other forever. Once the backoff is over, HomeBlocks' timer hands it off again.
    if (me() == 1) {
        auto const backoff = HB_DYNAMIC_CONFIG(craft_leadership_handoff_backoff_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_leadership_handoff_backoff_ms = 600'000; });
        auto const handed_off = g_helper->leaderships_handed_off();
        // A hand-off queued earlier (a retry's, an earlier election's) that runs while member 1 follows keeps the
        // backoff going.
        std::dynamic_pointer_cast< HomeBlocksImpl >(hb())->on_craft_group_leader(id);
        std::this_thread::sleep_for(std::chrono::seconds{1});
        EXPECT_TRUE(wait_until([&id] {
            auto const rd = group(id);
            if (!rd->is_leader() && !rd->get_leader_id().is_nil()) {
                (void)homeblocks::detail::sync_get(rd->become_leader());
            }
            return rd->is_leader();
        }));
        std::this_thread::sleep_for(std::chrono::seconds{2});
        EXPECT_TRUE(group(id)->is_leader()) << "kept within the backoff";
        EXPECT_EQ(g_helper->leaderships_handed_off(), handed_off);

        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_leadership_handoff_backoff_ms = 1000; });
        EXPECT_TRUE(wait_until([handed_off] { return g_helper->leaderships_handed_off() > handed_off; }));
        HB_SETTINGS_FACTORY().modifiable_settings(
            [backoff](auto& s) { s.craft_leadership_handoff_backoff_ms = backoff; });
    }
    EXPECT_TRUE(wait_until([&id] {
        auto const leader = group(id)->get_leader_id();
        return !leader.is_nil() && leader != member_id(1);
    }));
    ASSERT_TRUE(sync());
}
#endif

// HomeStore compacts a group's RAFT log. A member that falls behind the compaction catches up through a RAFT snapshot
// (resync.md 4.9): the leader serves it, the member installs it, and it ends with the group's commit, session and data,
// which it serves and keeps across a restart. So it does from a leader that restarted since the compaction: the tuple
// it serves is the one its record kept.
TEST_F(CraftVolumeMultiTest, MemberBehindTheCompactionCatchesUpThroughASnapshot) {
    // On here, on every member, whatever the default (an upgrade may turn it off), and back as it was on every way
    // out, so later tests don't inherit a change.
    // Batches of 1 MiB (256 pages) in regions of 2 MiB, so the data below spans batches and regions.
    struct restore_snapshot_serving {
        bool was{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        ~restore_snapshot_serving() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = was;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
            });
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
    });
    // Slot k's page: a dense run over two batches of region 1 into region 2, then a few pages far apart, the
    // volume's last one included.
    auto const page_of = [](int64_t k) -> uint64_t {
        constexpr std::array< uint64_t, 3 > sparse{4096, 100000, 262143};
        return k < 520 ? static_cast< uint64_t >(k) : sparse[k - 520];
    };
    constexpr int64_t k_slots = 523;
    constexpr int64_t k_w = k_slots - 1;
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(5);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(5)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());

    // The RAFT term member 2 has seen, before it misses the leader's restart (an election: a later term).
    uint64_t term_before = 0;
    if (me() == 2) {
        term_before = (*hb()->get_volume(id))->craft_dev()->raft_term();
        g_helper->stop();
    }
    ASSERT_TRUE(sync());

    // While member 2 is down, the leader commits entries it misses, then compacts its log past them.
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        auto const proposer = make_homestore_raft_proposer(rd, member_id(0));
        for (uint64_t i = 1; i <= 10; ++i) {
            CraftEntryHeader hdr{CraftEntryType::InternalLogin};
            auto login = login_key(i /* client_token */, i /* term */);
            auto const st = homeblocks::detail::sync_get(
                proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)}, as_blob(login)));
            ASSERT_TRUE(st) << st.error().message();
        }
    }
    ASSERT_TRUE(sync());

    // And data in session 10, which the client writes to each member it reaches, and the group commits.
    craft::client_hdr const hdr10{10 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() != 2) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 10; }));
        // HomeStore hands each committed entry's RAFT term to the device: the peer plane's fence.
        EXPECT_GE((*vol)->craft_dev()->raft_term(), 1u);
        if (me() == 0) { EXPECT_EQ((*vol)->craft_dev()->leader_raft_term(), (*vol)->craft_dev()->raft_term()); }
        for (int64_t k = 0; k < k_slots; ++k) {
            auto const w = write_slot(*vol, hdr10, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr10, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
        EXPECT_TRUE(res->empty_slots.empty());
        auto const rd = group(id);
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        g_barrier->publish(rd->get_last_commit_lsn());
    }
    ASSERT_TRUE(sync());

    // The leader restarts and takes leadership back: nuraft may elect member 1 meanwhile, as it weighs priorities only
    // to start an election. The snapshot its log was compacted on comes back with it: without it, its nuraft would stop
    // the process as member 2 asks for what the compaction dropped. Asked until it leads: become_leader() fails when
    // nuraft elects this member while it asks, which then asks in vain until its deadline.
    if (me() == 0) {
        g_helper->restart();
        auto const rd = group(id);
        ASSERT_NE(rd, nullptr);
        ASSERT_TRUE(wait_until([&rd] {
            return rd->is_leader() || (homeblocks::detail::sync_get(rd->become_leader()) && rd->is_leader());
        }));
        // A snapshot taken after the restart: the recovered volume doesn't restore its members, so the definition it
        // carries takes the group's. A receiver without a replica would refuse an empty list.
        auto const proposer = make_homestore_raft_proposer(rd, member_id(0));
        CraftEntryHeader hdr{CraftEntryType::InternalLogin};
        auto login = login_key(11 /* client_token */, 11 /* term */, k_w /* the data the group committed */);
        auto const st = homeblocks::detail::sync_get(
            proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        std::optional< HomeBlocksImpl::craft_snapshot_record > rec;
        ASSERT_TRUE(wait_until([&] {
            rec = impl->craft_snapshot(id);
            return rec && rec->lsn >= rd->get_last_commit_lsn();
        }));
        auto const obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
        ASSERT_TRUE(obj && std::holds_alternative< craft_snapshot::snapshot_meta >(*obj));
        auto def = std::get< craft_snapshot::snapshot_meta >(*obj).volume_def;
        auto const info = parse_create_volume(sisl::blob{def.data(), static_cast< uint32_t >(def.size())});
        ASSERT_TRUE(info);
        EXPECT_EQ(info->members.size(), 3u);
        g_barrier->publish(rd->get_last_commit_lsn());
    }
    ASSERT_TRUE(sync());

    if (me() == 2) { g_helper->start(); }
    ASSERT_TRUE(sync());

    if (me() == 2) {
        EXPECT_TRUE(wait_until([&id] { return group(id)->get_last_commit_lsn() >= g_barrier->published(); }))
            << "caught up past the compaction";
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 11; }))
            << "the session the snapshot carried (logins 1..11, compacted away)";
        EXPECT_FALSE((*vol)->craft_dev()->snapshot_installing());
        EXPECT_EQ((*vol)->craft_dev()->commit_lsn(), k_w);
        // The snapshot covers entries of the term the leader's restart began: its peer-plane fence is that term.
        EXPECT_GT((*vol)->craft_dev()->raft_term(), term_before);
        // The data the snapshot carried, which this member never received as writes: every batch of every region.
        craft::client_hdr const hdr11{11 /* term */, k_w /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k < k_slots; ++k) {
            EXPECT_TRUE(reads_back(*vol, hdr11, k_w, k, page_of(k))) << "slot " << k << " at page " << page_of(k);
        }
        // And it stays this member's own across a restart.
        g_helper->restart();
        auto again = hb()->get_volume(id);
        ASSERT_TRUE(again);
        ASSERT_TRUE(wait_until([&again] { return (*again)->craft_dev()->term() == 11; }));
        EXPECT_GT((*again)->craft_dev()->raft_term(), term_before) << "the fence survives the restart";
        for (int64_t k = 0; k < k_slots; ++k) {
            EXPECT_TRUE(reads_back(*again, hdr11, k_w, k, page_of(k)))
                << "slot " << k << " at page " << page_of(k) << ", after the restart";
        }
    }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_objects_sent), 0);
    }
    // The leader pinned the snapshot's W on every journal source before it sent anything (resync.md 4.8), and releases
    // it once every receiver reports, through the members' poll, that it committed past W_hi. The release commits
    // on every member.
    {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->retain_pins().empty(); }))
            << "the pin released once the receiver caught up";
    }
    ASSERT_TRUE(sync());
}

// Case 8, the receiver crashes (resync.md): an install interrupted by the receiver's restart resumes after the last
// region it made durable, as the same transfer (same snapshot, same donor), and completes. Its barrier holds across
// the restart.
TEST_F(CraftVolumeMultiTest, AnInstallTheReceiversRestartInterruptsResumesAfterItsLastRegion) {
    struct restore {
        bool was{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        ~restore() {
            HomeBlocksImpl::stall_snapshot_receive_for_test(0);
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = was;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
            });
            // On any way out: the tests after this one need every member up.
            if (!g_helper->inst()) { g_helper->start(); }
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
    });
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(40);
    auto const impl = [] { return std::dynamic_pointer_cast< HomeBlocksImpl >(hb()); };
    case8_member_2_behind_the_compaction(40);
    if (HasFatalFailure()) return;

    if (me() == 2) {
        // Regions 1 and 2 install; region 3 waits.
        HomeBlocksImpl::stall_snapshot_receive_for_test(3);
        g_helper->start();
        std::optional< HomeBlocksImpl::craft_snapshot_receive > rec;
        ASSERT_TRUE(wait_until([&] {
            rec = impl()->craft_snapshot_receive_record(id);
            return rec && rec->hdr.next_region == 3;
        })) << "regions 1 and 2 durable";
        auto const raft_idx = rec->hdr.raft_idx;
        EXPECT_EQ(rec->hdr.donor, member_id(0));
        // The donor is the header's: the record's meta stays version 1, which an older version still decodes.
        ASSERT_GE(rec->meta.size(), sizeof(craft_snapshot::object_header));
        craft_snapshot::object_header h;
        std::memcpy(&h, rec->meta.data(), sizeof(h));
        EXPECT_EQ(h.version, craft_snapshot::k_version);
        auto const before = (*hb()->get_volume(id))->craft_dev()->metrics_sample();
        EXPECT_TRUE(before.snapshot_installing);
        EXPECT_EQ(before.snapshot_regions_installed, 2);

        // The receiver crashes. Nothing installs after it comes back, until the check below.
        HomeBlocksImpl::stall_snapshot_receive_for_test(1);
        g_helper->restart();
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const dev = (*vol)->craft_dev();
        ASSERT_NE(dev, nullptr);
        EXPECT_TRUE(dev->snapshot_installing()) << "the barrier came back with the restart";
        // The leader sends the snapshot again from its object 0. The same transfer resumes at region 3: the receiver
        // notes 2 regions installed. Starting over would note 0.
        ASSERT_TRUE(wait_until([dev] { return dev->metrics_sample().snapshot_regions > 0; })) << "the transfer resumed";
        EXPECT_EQ(dev->metrics_sample().snapshot_regions_installed, 2) << "resumed after region 2, not from region 1";
        rec = impl()->craft_snapshot_receive_record(id);
        ASSERT_TRUE(rec);
        EXPECT_EQ(rec->hdr.raft_idx, raft_idx) << "the same snapshot";
        EXPECT_EQ(rec->hdr.next_region, 3u);
        EXPECT_EQ(rec->hdr.donor, member_id(0));

        HomeBlocksImpl::stall_snapshot_receive_for_test(0);
        EXPECT_TRUE(wait_until([&id] { return group(id)->get_last_commit_lsn() >= g_barrier->published(); }))
            << "caught up past the compaction";
        case8_expect_installed(id);
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl()->metrics(), craft_snapshot_installs), 0);
    }
    ASSERT_TRUE(sync());

    {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->retain_pins().empty(); }))
            << "the pin released once the receiver caught up";
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}

// Case 8, the leader fails (resync.md): the leader stops mid-install. The group can't elect member 1 meanwhile: member
// 2, receiving a snapshot right after its start, denies every pre-vote until the install ends (nuraft: see
// docs/craft/api.md, Limitations), so it has no leader until member 0 is back. Then whoever leads sends member 2 a
// snapshot: member 0's again, which resumes, or member 1's, a new snapshot point, which starts over. Either way the
// install completes from that donor, with every slot.
TEST_F(CraftVolumeMultiTest, AnInstallWhoseLeaderStopsCompletesOnceTheGroupLeadsAgain) {
    struct restore {
        bool was{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        ~restore() {
            HomeBlocksImpl::stall_snapshot_receive_for_test(0);
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = was;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
            });
            // On any way out: the tests after this one need every member up.
            if (!g_helper->inst()) { g_helper->start(); }
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
    });
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(41);
    auto const impl = [] { return std::dynamic_pointer_cast< HomeBlocksImpl >(hb()); };
    case8_member_2_behind_the_compaction(41);
    if (HasFatalFailure()) return;

    // Member 2 installs regions 1 and 2 of the leader's snapshot; region 3 waits.
    int64_t first_idx = -1;
    if (me() == 2) {
        HomeBlocksImpl::stall_snapshot_receive_for_test(3);
        g_helper->start();
        std::optional< HomeBlocksImpl::craft_snapshot_receive > rec;
        ASSERT_TRUE(wait_until([&] {
            rec = impl()->craft_snapshot_receive_record(id);
            return rec && rec->hdr.next_region == 3;
        })) << "regions 1 and 2 durable";
        EXPECT_EQ(rec->hdr.donor, member_id(0));
        first_idx = rec->hdr.raft_idx;
    }
    ASSERT_TRUE(sync());

    // Member 1, should it lead next, needs a snapshot of its own to send: nuraft sends a member that is receiving one
    // the leader's latest.
    if (me() == 1) {
        auto const rd = group(id);
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        std::optional< HomeBlocksImpl::craft_snapshot_record > rec;
        ASSERT_TRUE(wait_until([&] {
            rec = impl()->craft_snapshot(id);
            return rec && rec->lsn >= rd->get_last_commit_lsn() && !rec->meta.empty();
        })) << "a snapshot to serve";
    }
    ASSERT_TRUE(sync());

    // The leader stops mid-install, and comes back.
    if (me() == 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        g_helper->start();
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr;
        }));
    }
    ASSERT_TRUE(sync());

    if (me() == 2) {
        HomeBlocksImpl::stall_snapshot_receive_for_test(0);
        case8_expect_installed(id);
        if (auto const rec = impl()->craft_snapshot_receive_record(id); rec) {
            // The leader that served it named itself: a resume from member 0, or a new snapshot point from either.
            EXPECT_TRUE(rec->hdr.donor == member_id(0) || rec->hdr.donor == member_id(1))
                << "donor " << boost::uuids::to_string(rec->hdr.donor) << ", snapshot at " << rec->hdr.raft_idx
                << " (first at " << first_idx << ")";
        }
    }
    ASSERT_TRUE(sync());
    // Member 0, back just before, may not know a leader yet (NOT_LEADER): asked again until one takes it, as OM does.
    if (me() == 0) { resend_delete(id); }
    expect_deleted_here(id);
    ASSERT_TRUE(sync());
}

// A member without a replica (its CreateVolume apply failed) that falls behind the compaction gets its replica from
// the snapshot (resync.md 4.9): the receiver makes it from the volume definition the snapshot carries, behind the
// install barrier from before it's published, so no client or peer takes the empty replica for the volume. Its intent
// (k_volume_pending), saved before the replica, brings it back held after a restart that came before the install
// began, and the install then completes: the replica has the group's session and data, and keeps them across a
// restart.
TEST_F(CraftVolumeMultiTest, AMemberWithoutAReplicaGetsOneFromASnapshot) {
    struct restore_snapshot_serving {
        bool was{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        ~restore_snapshot_serving() {
            HB_SETTINGS_FACTORY().modifiable_settings([w = was](auto& s) { s.craft_snapshot_enabled = w; });
            HomeBlocksImpl::hold_snapshot_bootstrap_for_test(false);
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_snapshot_enabled = true; });
    auto const impl = [] { return std::dynamic_pointer_cast< HomeBlocksImpl >(hb()); };
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(29);
    if (me() == 2) { impl()->fail_craft_create_applies_for_test(1); }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(29)));
        ASSERT_TRUE(vol) << vol.error().message();
        g_barrier->publish(group(id)->get_last_append_lsn());
    }
    ASSERT_TRUE(sync());
    if (me() == 2) {
        auto const created_at = g_barrier->published();
        ASSERT_TRUE(wait_until([&id, created_at] {
            auto const rd = group(id);
            return rd != nullptr && rd->get_last_commit_lsn() >= created_at;
        }));
        ASSERT_FALSE(hb()->get_volume(id)) << "its apply failed";
        // Checkpointed, so the restart doesn't commit CreateVolume again (and make the replica after all).
        ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->cp_mgr().trigger_cp_flush(true /* force */)));
        g_helper->stop();
    } else {
        ASSERT_TRUE(wait_until([&id] { return hb()->get_volume(id).has_value(); }));
    }
    ASSERT_TRUE(sync());

    // While member 2 is down: a session, data, and a compaction past all of it.
    constexpr int64_t k_slots = 8;
    constexpr int64_t k_w = k_slots - 1;
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 1000; };
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() != 2) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        for (int64_t k = 0; k < k_slots; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
        auto const rd = group(id);
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        g_barrier->publish(rd->get_last_commit_lsn());
    }
    ASSERT_TRUE(sync());

    // Member 2 comes back, its receiver held once it made the replica: the replica is published behind the barrier,
    // and the intent is saved.
    if (me() == 2) {
        HomeBlocksImpl::hold_snapshot_bootstrap_for_test(true);
        g_helper->start();
        bool exposed = false; // published, not installed, and not behind the barrier
        ASSERT_TRUE(wait_until([&id, &exposed] {
            auto const vol = hb()->get_volume(id);
            if (!vol || (*vol)->craft_dev() == nullptr) return false;
            if (!(*vol)->craft_dev()->snapshot_installing() && (*vol)->craft_dev()->commit_lsn() < k_w) exposed = true;
            return true;
        })) << "a replica made from the snapshot";
        EXPECT_FALSE(exposed);
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE((*vol)->craft_dev()->snapshot_installing()) << "published without its barrier";
        EXPECT_TRUE(impl()->has_craft_snapshot_receive(id)) << "the install's intent";
        EXPECT_FALSE(write_slot(*vol, hdr, 0, 0)) << "the barrier admits no write";

        // A restart before the install began: the intent holds the empty replica behind the barrier again.
        g_helper->restart();
        vol = hb()->get_volume(id);
        ASSERT_TRUE(vol) << "the replica the snapshot made, recovered";
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev() != nullptr; }));
        EXPECT_TRUE((*vol)->craft_dev()->snapshot_installing()) << "the intent held it at the restart";
        EXPECT_FALSE(write_slot(*vol, hdr, 0, 0)) << "the barrier admits no write";
        EXPECT_TRUE((*vol)->craft_dev()->pending_joiner()) << "a joiner, saved before it served";

        // Released, the receiver installs the snapshot nuraft sends again.
        HomeBlocksImpl::hold_snapshot_bootstrap_for_test(false);
        EXPECT_TRUE(wait_until([&id] { return group(id)->get_last_commit_lsn() >= g_barrier->published(); }))
            << "caught up past the compaction";
        EXPECT_TRUE(wait_until([&vol] {
            return !(*vol)->craft_dev()->snapshot_installing() && (*vol)->craft_dev()->commit_lsn() == k_w;
        }));
        EXPECT_EQ((*vol)->craft_dev()->term(), 7u);
        EXPECT_TRUE(wait_until([&id, &impl] { return !impl()->has_craft_snapshot_receive(id); })) << "the record stays";
        craft::client_hdr const read_hdr{7 /* term */, k_w /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k < k_slots; ++k) {
            EXPECT_TRUE(reads_back(*vol, read_hdr, k_w, k, page_of(k))) << "slot " << k;
        }
        g_helper->restart();
        auto again = hb()->get_volume(id);
        ASSERT_TRUE(again);
        ASSERT_TRUE(wait_until([&again] { return (*again)->craft_dev() != nullptr; }));
        EXPECT_FALSE((*again)->craft_dev()->snapshot_installing());
        for (int64_t k = 0; k < k_slots; ++k) {
            EXPECT_TRUE(reads_back(*again, read_hdr, k_w, k, page_of(k))) << "slot " << k << ", after the restart";
        }
        // A joiner (Case 7), across the restart too: its lack of a slot is no evidence until it holds every slot up to
        // the client's swap point. The install brought it to k_w; the client swapped it in at k_w.
        EXPECT_TRUE((*again)->craft_dev()->pending_joiner()) << "the client hasn't said where it swapped it in";
        auto const swapped = homeblocks::detail::sync_get(homeblocks::swap_point(*again, hdr, k_w));
        ASSERT_TRUE(swapped) << swapped.error().message();
        EXPECT_EQ((*again)->craft_dev()->first_target(), k_w + 1);
        EXPECT_FALSE((*again)->craft_dev()->pending_joiner()) << "it holds every slot up to the swap point";
    }
    ASSERT_TRUE(sync());
}

#ifdef _PRERELEASE
// The retention cap (resync.md 4.8, Case 6). The peers of a member silenced past the cap stop keeping the slots it
// lacks: their reclaim goes past the set-wide committed prefix its stale commit_lsn holds back. The leader then
// compacts its RAFT log past the member (compact_craft_logs(), every second), so that nuraft sends it a snapshot once
// it is back. The member installs it, fetches the slots above the snapshot's W from its peers' journals (the transfer
// pinned them at W), and its reads open at the group's commit. The pin is then released on every member.
TEST_F(CraftVolumeMultiTest, AMemberSilencedPastTheRetentionCapCatchesUpThroughASnapshot) {
    // On, on every member, and back as they were on every way out. Batches of 1 MiB in regions of 2 MiB, as above.
    struct restore_settings {
        bool snapshots{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        bool compaction{HB_DYNAMIC_CONFIG(craft_log_compaction_enabled)};
        uint32_t interval_s{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
        uint64_t cap{HB_DYNAMIC_CONFIG(craft_journal_retention_slots)};
        ~restore_settings() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = snapshots;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
                s.craft_log_compaction_enabled = compaction;
                s.craft_log_compaction_interval_s = interval_s;
                s.craft_journal_retention_slots = cap;
            });
        }
    } const restore;
    // The first Sync commits slots 0..k_w. The cap lets the peers reclaim them up to k_w - k_cap, past
    // all_committed_lsn, which the client leaves at -1 (member 2 has none of them). The snapshot is taken then: its W
    // is k_w. The second Sync commits slots k_w + 1..k_last, written after it: above W, and within the cap, so they
    // stay in the peers' journals for member 2 to fetch.
    constexpr uint64_t k_cap = 64;
    constexpr int64_t k_w = 199;
    constexpr int64_t k_last = k_w + 40;
    constexpr int64_t k_reclaim = k_w - static_cast< int64_t >(k_cap);
    static_assert(k_reclaim > -1, "the cap reclaims past all_committed_lsn");
    static_assert(k_last - static_cast< int64_t >(k_cap) < k_w, "the slots above W stay in the journals");
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
        s.craft_log_compaction_enabled = true;
        s.craft_log_compaction_interval_s = 1;
        s.craft_journal_retention_slots = k_cap;
    });
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 1000; }; // regions apart
    // Not kept: member 2's instance goes with its stop.
    auto const impl = [] { return std::dynamic_pointer_cast< HomeBlocksImpl >(hb()); };
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(31);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(31)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());
    if (me() == 2) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    // While member 2 is down: a session, and slots 0..k_w, which the client writes to each member it reaches, and the
    // group commits.
    craft::client_hdr const hdr{3 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(31 /* client_token */, 3 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() != 2) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 3; }));
        for (int64_t k = 0; k <= k_w; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
        EXPECT_TRUE(res->empty_slots.empty());
    }
    ASSERT_TRUE(sync());

    // The commit crosses the checkpoint interval, so the peers' durable commit reaches k_w; the cap lets their reclaim
    // pass all_committed_lsn, to k_cap slots below the tail.
    if (me() != 2) {
        auto const dev = (*hb()->get_volume(id))->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= k_reclaim; }))
            << "reclaimed to " << dev->reclaimed_upto();
        EXPECT_EQ(dev->reclaimed_upto(), k_reclaim) << "no further than the cap lets it";
    }
    ASSERT_TRUE(sync());

    // Member 2 lacks the Sync, and its peers no longer hold every slot the Sync commits. Once member 2 has counted as
    // behind for an interval, the leader compacts its RAFT log through the Sync, on a snapshot it can serve: W is k_w.
    if (me() == 0) {
        auto const dev = (*hb()->get_volume(id))->craft_dev();
        auto const marks = dev->sync_marks_for_test();
        auto const mark = std::ranges::find_if(marks, [](auto const& m) { return m.first == k_w; });
        ASSERT_TRUE(mark != marks.end()) << "the Sync's mark";
        auto const sync_idx = mark->second;
        EXPECT_TRUE(wait_until([dev, sync_idx] { return dev->log_compacted_past(sync_idx - 1); }))
            << "compacted through the Sync, at RAFT index " << sync_idx;
        std::optional< HomeBlocksImpl::craft_snapshot_record > rec;
        ASSERT_TRUE(wait_until([&] {
            rec = impl()->craft_snapshot(id);
            return rec && rec->lsn >= sync_idx && !rec->meta.empty();
        })) << "a snapshot to serve";
        auto const obj = craft_snapshot::decode(rec->meta.data(), rec->meta.size());
        ASSERT_TRUE(obj && std::holds_alternative< craft_snapshot::snapshot_meta >(*obj));
        auto const& tuple = std::get< craft_snapshot::snapshot_meta >(*obj).tuple;
        EXPECT_EQ(tuple.data_watermark, k_w) << "W";
        EXPECT_EQ(tuple.sync_watermark, k_w);
        EXPECT_EQ(tuple.session_term, 3u);
        // Counted once the compaction's trigger returns, after the snapshot is recorded. Member 2 is still down, so
        // the leader reports it behind.
        using namespace sisl; // the metric's name literal
        EXPECT_TRUE(wait_until([&impl] { return COUNTER_VALUE(impl()->metrics(), craft_log_compactions) > 0; }))
            << "the compaction counted";
        EXPECT_TRUE(wait_until([dev, sync_idx] { return dev->metrics_sample().log_compacted_through >= sync_idx; }))
            << "metrics: compacted through the Sync";
        EXPECT_GT(dev->metrics_sample().member_lag_raft_entries, 0) << "metrics: member 2's lag";
    }
    ASSERT_TRUE(sync());

    // Then slots k_w + 1..k_last and their Sync, a RAFT entry after the snapshot. Within the cap, the peers' reclaim
    // stays below W.
    craft::client_hdr const hdr_w{3 /* term */, k_w /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() != 2) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        for (int64_t k = k_w + 1; k <= k_last; ++k) {
            auto const w = write_slot(*vol, hdr_w, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    int64_t objects_sent = 0;
    if (me() == 0) {
        using namespace sisl; // the metric's name literal
        auto const hbi = impl();
        objects_sent = COUNTER_VALUE(hbi->metrics(), craft_snapshot_objects_sent);
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr_w, k_last));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_last);
        EXPECT_TRUE(res->empty_slots.empty());
        g_barrier->publish(group(id)->get_last_commit_lsn());
    }
    ASSERT_TRUE(sync());
    if (me() != 2) {
        EXPECT_LT((*hb()->get_volume(id))->craft_dev()->reclaimed_upto(), k_w) << "the slots above W stay";
    }

    // Member 2 comes back behind the compacted log, and nuraft sends it the snapshot. It installs slots 0..k_w from it,
    // and the second Sync, applied after it, has it fetch the rest from its peers' journals: its journal starts at W,
    // so its commit reaches k_last only through them. Its reads then open.
    if (me() == 2) {
        g_helper->start();
        EXPECT_TRUE(wait_until([&id] { return group(id)->get_last_commit_lsn() >= g_barrier->published(); }))
            << "caught up past the compaction";
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const dev = (*vol)->craft_dev();
        ASSERT_NE(dev, nullptr);
        EXPECT_TRUE(wait_until([dev] { return !dev->snapshot_installing() && dev->commit_lsn() == k_last; }))
            << "commit_lsn " << dev->commit_lsn();
        EXPECT_EQ(dev->term(), 3u) << "the session the snapshot carried (its login was compacted away)";
        {
            using namespace sisl;
            EXPECT_GT(COUNTER_VALUE(impl()->metrics(), craft_snapshot_installs), 0) << "the install counted";
            auto const s = dev->metrics_sample();
            EXPECT_EQ(s.commit_lsn, k_last);
            EXPECT_EQ(s.missing_slots, 0);
            EXPECT_FALSE(s.snapshot_installing);
            EXPECT_EQ(s.snapshot_regions, 0) << "the progress cleared when the install ended";
        }
        craft::client_hdr const read_hdr{3 /* term */, k_last /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k <= k_last; ++k) {
            EXPECT_TRUE(reads_back(*vol, read_hdr, k_last, k, page_of(k))) << "slot " << k << " at page " << page_of(k);
        }
    }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        using namespace sisl;
        auto const hbi = impl();
        EXPECT_GT(COUNTER_VALUE(hbi->metrics(), craft_snapshot_objects_sent), objects_sent) << "the leader served it";
    }
    // The transfer pinned W on every member's journal before it sent anything. Once member 2 reports that it committed
    // past W_hi, the pin is released on every member.
    {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->retain_pins().empty(); }))
            << "the pin released once the receiver caught up";
    }
    ASSERT_TRUE(sync());

    // Deleted, so the tests after this one have its chunks: the suite's devices hold only so many volumes.
    if (me() == 0) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}
#endif

// Every member's device proposes through its own RAFT group: a follower refuses a resolution as not the leader, and the
// leader takes it on (refusing it only for its invalid upper bound).
TEST_F(CraftVolumeMultiTest, OnlyTheLeaderRunsAResolution) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(7);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(7)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(wait_until([&id] {
        auto rd = group(id);
        return rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    auto const r = homeblocks::detail::sync_get(
        homeblocks::request_resolution(*vol, craft::client_hdr{0 /* term */, -1, -1}, -1 /* upto */));
    ASSERT_FALSE(r);
    if (group(id)->is_leader()) {
        EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument)) << r.error().message();
    } else {
        EXPECT_EQ(r.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER)) << r.error().message();
    }
    ASSERT_TRUE(sync());
}

// Payload transfer (resync.md §4.3): a member that missed a data write is served the slot's bytes by a peer once a Sync
// commits it, journals them, and reads them back. Before, a data slot a member lacked stayed missing there.
TEST_F(CraftVolumeMultiTest, AMemberThatMissedADataWriteIsServedItsBytes) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(30);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(30)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(wait_until([&id] {
        auto rd = group(id);
        return rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    // Term 0 needs no login. Every member gets every slot but member 2, which misses slot k_missed.
    craft::client_hdr const hdr{0 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    constexpr int64_t k_slots = 6;
    constexpr int64_t k_missed = 3;
    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    for (int64_t k = 0; k < k_slots; ++k) {
        if (me() == 2 && k == k_missed) continue;
        auto const w = write_slot(*vol, hdr, k, static_cast< uint64_t >(k));
        ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
    }
    ASSERT_TRUE(sync());

    // The leader's Sync commits every slot: member 2 fetches the one it lacks (pre-resolution, if it leads; catch-up,
    // if not).
    if (group(id)->is_leader()) {
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_slots - 1));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_slots - 1);
        EXPECT_TRUE(res->empty_slots.empty());
    }
    ASSERT_TRUE(sync());
    if (me() == 2) {
        EXPECT_TRUE(wait_until([&vol, &hdr] { return reads_back(*vol, hdr, k_slots - 1, k_missed, k_missed); }))
            << "slot " << k_missed << " never arrived with its bytes";
    }
    for (int64_t k = 0; k < k_slots; ++k)
        EXPECT_TRUE(reads_back(*vol, hdr, k_slots - 1, k, static_cast< uint64_t >(k))) << "slot " << k;
    ASSERT_TRUE(sync());
}

// A leader cut off from its group doesn't wait out the outage: its proposal times out, outcome unknown.
// A follower's login redirects to the leader (S7, SDSTOR-22893), with no geometry: homeblocks::login() fills it in only
// for a session it installed. A redirect needs no peer transport.
TEST_F(CraftVolumeMultiTest, LoginOnAFollowerRedirectsWithoutGeometry) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(16);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(16)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(wait_until([&id] {
        auto rd = group(id);
        return rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (!group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const r = homeblocks::detail::sync_get(homeblocks::login(*vol, 42 /* client_token */));
        ASSERT_TRUE(r) << r.error().message();
        EXPECT_EQ(r->term, 0u);
        EXPECT_EQ(r->leader_hint, group(id)->get_leader_id());
        EXPECT_EQ(r->lba_size, 0u);
        EXPECT_EQ(r->capacity, 0u);
        EXPECT_EQ(r->max_tx, 0u);
        EXPECT_TRUE(r->members.empty());
    }
    ASSERT_TRUE(sync());
}

TEST_F(CraftVolumeMultiTest, ProposalWithoutQuorumTimesOut) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(8);
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(8)));
        ASSERT_TRUE(vol) << vol.error().message();
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        auto const page = static_cast< uint32_t >((*vol)->info()->page_size);
        sisl::io_blob_safe data(page, 512);
        std::memset(data.bytes(), 'a', page);
        auto const w = homeblocks::detail::sync_get(homeblocks::async_write(
            *vol, hdr, 0 /* dlsn */, 0, page, sisl::sg_list{.size = page, .iovs = {iovec{data.bytes(), page}}}));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 1000; });
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const r = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, 0 /* upto */));
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        ASSERT_FALSE(r);
        EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out)) << r.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->start(); }
    ASSERT_TRUE(sync());
}

#ifdef _PRERELEASE
// A proposal that times out hasn't failed: the group may still commit its entry, and every member applies it. Here the
// leader holds its own apply past the deadline, so its proposer is told timed_out while the group commits the entry;
// once the apply resumes, the entry applies there too.
TEST_F(CraftVolumeMultiTest, ATimedOutProposalStillAppliesOnEveryMember) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(13);
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(13)));
        ASSERT_TRUE(vol) << vol.error().message();
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
    }
    // Every member in the session and holding slot 0, as the client's write to each replica leaves it.
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr && (*vol)->craft_dev()->term() == 7;
    }));
    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    auto const page = static_cast< uint32_t >((*vol)->info()->page_size);
    sisl::io_blob_safe data(page, 512);
    std::memset(data.bytes(), 'a', page);
    auto const w = homeblocks::detail::sync_get(homeblocks::async_write(
        *vol, hdr, 0 /* dlsn */, 0, page, sisl::sg_list{.size = page, .iovs = {iovec{data.bytes(), page}}}));
    ASSERT_TRUE(w) << w.error().message();
    ASSERT_TRUE(sync());

    if (me() == 0) {
        (*vol)->craft_dev()->pause_apply();
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 500; });
        auto const r = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, 0 /* upto */));
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        EXPECT_EQ((*vol)->craft_dev()->commit_lsn(), -1) << "applied while held";
        (*vol)->craft_dev()->resume_apply();
        ASSERT_FALSE(r);
        EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out)) << r.error().message();
    }
    EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() == 0; }));
    ASSERT_TRUE(sync());
}
#endif

// A shutdown ends the CRAFT proposals in flight before it waits for the requests in flight: a resolution whose
// proposal has neither a deadline nor a quorum would otherwise hold it forever.
TEST_F(CraftVolumeMultiTest, ShutdownEndsAProposalWithoutADeadline) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(10);
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(10)));
        ASSERT_TRUE(vol) << vol.error().message();
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        auto const page = static_cast< uint32_t >((*vol)->info()->page_size);
        sisl::io_blob_safe data(page, 512);
        std::memset(data.bytes(), 'a', page);
        auto const w = homeblocks::detail::sync_get(homeblocks::async_write(
            *vol, hdr, 0 /* dlsn */, 0, page, sisl::sg_list{.size = page, .iovs = {iovec{data.bytes(), page}}}));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 0; });
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        // Not held: the device must not outlive the shutdown, which may free it. Only the fallback below uses it.
        std::weak_ptr< CraftReplDev > const dev = (*vol)->craft_dev_ref();
        std::weak_ptr< volume > const watched = *vol;
        // The request holds the volume until it ends, which is before the shutdown ends: no handle outlives that.
        auto resolved = std::async(std::launch::async, [vol = std::move(*vol), hdr]() mutable {
            auto r = homeblocks::detail::sync_get(homeblocks::request_resolution(vol, hdr, 0 /* upto */));
            vol.reset();
            return r;
        });
        EXPECT_TRUE(wait_until([&watched] {
            auto const v = watched.lock();
            return v && v->num_outstanding_reqs() > 0;
        }));
        std::this_thread::sleep_for(std::chrono::seconds{1}); // it waits on its proposal by now
        auto stopped = std::async(std::launch::async, [] { g_helper->stop(); });
        bool const in_time = stopped.wait_for(std::chrono::seconds{30}) == std::future_status::ready;
        EXPECT_TRUE(in_time) << "the shutdown waited on a proposal without a deadline";
        if (!in_time) { // what the shutdown should have done: it ends now
            if (auto const d = dev.lock()) { d->stop_proposing(); }
        }
        stopped.wait();
        auto const r = resolved.get();
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        g_helper->start(); // first: the cases after this one need it
        ASSERT_FALSE(r);
        EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out)) << r.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->start(); }
    ASSERT_TRUE(sync());
}

// A member that isn't the leader proposes through its group: the leader commits the entry, every member applies it,
// and the proposer is told the outcome of its own apply.
TEST_F(CraftVolumeMultiTest, AFollowersProposalIsForwardedToTheLeader) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(14);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(14)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    // Member 0's view decides which follower proposes, so that exactly one does.
    if (me() == 0) {
        uint32_t follower = 0;
        while (member_id(follower) == group(id)->get_leader_id()) {
            ++follower;
        }
        g_barrier->publish(follower);
    }
    ASSERT_TRUE(sync());

    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    if (me() == static_cast< uint32_t >(g_barrier->published())) {
        auto const rd = group(id);
        ASSERT_FALSE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(me()))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        EXPECT_EQ((*vol)->craft_dev()->term(), 7u) << "the proposal completed before its apply here";
    }
    EXPECT_TRUE(
        wait_until([&vol] { return (*vol)->craft_dev()->term() == 7 && (*vol)->craft_dev()->client_token() == 42; }));
    ASSERT_TRUE(sync());
}

// Two logins for the same term both commit. The later one is ignored as it applies, and its proposer learns that it
// lost: the group hands each proposer its own entry's outcome.
TEST_F(CraftVolumeMultiTest, ALoginThatLostItsTermFailsStaleTerm) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(15);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(15)));
        ASSERT_TRUE(vol) << vol.error().message();
        auto const proposer = make_homestore_raft_proposer(group(id), member_id(0));
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto winner = login_key(42 /* client_token */, 7 /* term */);
        auto const won = homeblocks::detail::sync_get(proposer->propose(
            sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(winner)));
        ASSERT_TRUE(won) << won.error().message();
        auto loser = login_key(43 /* client_token */, 7 /* term */);
        auto const lost = homeblocks::detail::sync_get(
            proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(loser)));
        ASSERT_FALSE(lost);
        EXPECT_EQ(lost.error(), craft::make_error_condition(craft::craft_error::STALE_TERM)) << lost.error().message();
        EXPECT_EQ((*vol)->craft_dev()->client_token(), 42u);
    }
    ASSERT_TRUE(sync());
}

// A member that isn't the leader deletes the partition: its DeleteVolume is forwarded to the leader and commits, every
// member leaves the group as it applies it, and each member's replica goes when HomeStore's reaper destroys the group.
// The delete answers once the leader accepted the entry, which may not have applied on this member yet: a repeat there
// proposes another DeleteVolume, which changes nothing, or finds the partition deleted.
TEST_F(CraftVolumeMultiTest, AFollowerDeletesThePartitionOnEveryMember) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(22);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(22)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    // Member 0's view decides which follower deletes, so that exactly one does.
    if (me() == 0) {
        uint32_t follower = 0;
        while (member_id(follower) == group(id)->get_leader_id()) {
            ++follower;
        }
        g_barrier->publish(follower);
    }
    ASSERT_TRUE(sync());
    if (me() == static_cast< uint32_t >(g_barrier->published())) {
        ASSERT_FALSE(group(id)->is_leader());
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
        auto const again = homeblocks::detail::sync_get(hb()->remove_volume(id));
        EXPECT_TRUE(again || again.error() == make_error_condition(volume_error::UNKNOWN_VOLUME))
            << again.error().message();
    }
    EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}

// A failed create's rollback can run on a member that doesn't lead: with forwarding, a create proposes from any member.
// It deletes the group with a DeleteVolume, which is forwarded like any CRAFT entry, so every member leaves the group
// and removes its replica (HomeStore's own destroy stays leader-only: from a follower it failed NOT_LEADER and left the
// group behind). Run here as the rollback of a create that succeeded, on a follower.
TEST_F(CraftVolumeMultiTest, ARollbackOnAFollowerDeletesTheGroup) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(23);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(23)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() == 0) {
        uint32_t follower = 0;
        while (member_id(follower) == group(id)->get_leader_id()) {
            ++follower;
        }
        g_barrier->publish(follower);
    }
    ASSERT_TRUE(sync());
    if (me() == static_cast< uint32_t >(g_barrier->published())) {
        ASSERT_FALSE(group(id)->is_leader());
        std::dynamic_pointer_cast< HomeBlocksImpl >(hb())->remove_craft_group(id);
    }
    EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}

// A member down while its partition is deleted comes back to a group its peers have left: nobody answers it, so it
// keeps the group and its replica, and lists the partition, until it purges them. Purged, nothing of the partition
// remains there, also after a restart.
TEST_F(CraftVolumeMultiTest, AMemberThatMissedTheDeletePurgesItsCopy) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(24);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(24)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() == 2) { g_helper->stop(); }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (me() != 2) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());

    if (me() == 2) {
        g_helper->start();
        auto const ids = hb()->partition_ids().value();
        EXPECT_NE(std::ranges::find(ids, id), ids.end()) << "its peers left the group, it didn't";
        EXPECT_TRUE(hb()->get_volume(id));

        auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
        ASSERT_TRUE(purged) << purged.error().message();
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
        g_helper->restart();
        EXPECT_FALSE(hb()->get_volume(id));
        EXPECT_EQ(group(id), nullptr);
        auto const after = hb()->partition_ids().value();
        EXPECT_EQ(std::ranges::find(after, id), after.end());
    }
    ASSERT_TRUE(sync());
}

// A delete without a quorum times out, and nothing is deleted yet. Its entry stays in the leader's log and usually
// commits once the quorum is back (a member elected leader before it caught up would drop it). OM resends a delete that
// timed out: the resend answers not found (the first one committed) or deletes the partition itself. Either way every
// member ends without the group and its replica (a member back too late for the delete is purged).
TEST_F(CraftVolumeMultiTest, ADeleteWithoutAQuorumTimesOutAndAResendCompletesIt) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(25);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(25)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        ASSERT_TRUE(group(id)->is_leader());
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 1000; });
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        ASSERT_FALSE(deleted);
        EXPECT_EQ(deleted.error(), std::make_error_condition(std::errc::timed_out)) << deleted.error().message();
        EXPECT_TRUE(hb()->get_volume(id)) << "nothing deleted yet";
        EXPECT_FALSE(is_going_away(*group(id)));
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->start(); }
    ASSERT_TRUE(sync());
    if (me() == 0) { resend_delete(id); }
    ASSERT_TRUE(sync());
    expect_deleted_here(id);
    ASSERT_TRUE(sync());
}

// A shutdown doesn't wait on a delete, even one without a deadline (craft_raft_propose_timeout_ms 0) waiting on a
// quorum that isn't there: the delete ends with timed_out (its entry may still commit). Resent once the members are
// back, it completes.
TEST_F(CraftVolumeMultiTest, ShutdownEndsADeleteWithoutADeadline) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(26);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(26)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        // The group isn't held: it must not outlive the shutdown, which may free it.
        ASSERT_TRUE(group(id)->is_leader());
        auto const appended = group(id)->get_last_append_lsn();
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 0; });
        auto deleting =
            std::async(std::launch::async, [&id] { return homeblocks::detail::sync_get(hb()->remove_volume(id)); });
        // Proposed: it waits on its commit now.
        EXPECT_TRUE(wait_until([&id, appended] {
            auto const rd = group(id);
            return rd && rd->get_last_append_lsn() > appended;
        }));
        // A hung shutdown can't be cancelled, and the future's destructor would wait on it too: abort instead.
        auto stopped = std::async(std::launch::async, [] { g_helper->stop(); });
        RELEASE_ASSERT(stopped.wait_for(std::chrono::seconds{30}) == std::future_status::ready,
                       "the shutdown waited on a delete without a deadline");
        auto const deleted = deleting.get();
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        g_helper->start(); // first: the cases after this one need it
        ASSERT_FALSE(deleted);
        EXPECT_EQ(deleted.error(), std::make_error_condition(std::errc::timed_out)) << deleted.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->start(); }
    ASSERT_TRUE(sync());
    if (me() == 0) { resend_delete(id); }
    ASSERT_TRUE(sync());
    expect_deleted_here(id);
    ASSERT_TRUE(sync());
}

// A delete on a group without a leader answers NOT_LEADER at once and proposes nothing: here the one member up
// restarted, and can't win an election alone. Back with its peers, the partition is whole until deleted again.
TEST_F(CraftVolumeMultiTest, ADeleteWithoutALeaderAnswersNotLeaderAndProposesNothing) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(27);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(27)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        g_helper->restart();
        auto const rd = group(id);
        ASSERT_NE(rd, nullptr);
        auto const appended = rd->get_last_append_lsn();
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_FALSE(deleted);
        EXPECT_EQ(deleted.error(), craft::make_error_condition(craft::craft_error::NOT_LEADER))
            << deleted.error().message();
        EXPECT_TRUE(rd->get_leader_id().is_nil());
        EXPECT_EQ(rd->get_last_append_lsn(), appended) << "nothing proposed";
        EXPECT_FALSE(is_going_away(*rd));
        EXPECT_TRUE(hb()->get_volume(id));
        // Nothing proposed, nothing left to commit: a create retry here gets the volume back.
        auto const retried = homeblocks::detail::sync_get(hb()->create_volume(vol_info(27)));
        ASSERT_TRUE(retried) << retried.error().message();
        EXPECT_EQ(*retried, hb()->get_volume(id).value_or(nullptr));
    }
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->start(); }
    ASSERT_TRUE(sync());
    if (me() == 0) { resend_delete(id); }
    ASSERT_TRUE(sync());
    expect_deleted_here(id);
    ASSERT_TRUE(sync());
}

// A purge here ends the waits on its group that have neither a deadline (craft_raft_propose_timeout_ms 0) nor a quorum:
// a delete's, which answers not found once the reaper (a second here) stops the group's RAFT server, which cancels its
// proposal, and a request's, which ends with timed_out as the replica's removal starts, so that the replica goes. The
// members that were down keep the group until they purge it.
TEST_F(CraftVolumeMultiTest, APurgeEndsTheWaitsOnItsGroup) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(28);
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(28)));
        ASSERT_TRUE(vol) << vol.error().message();
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        auto const page = static_cast< uint32_t >((*vol)->info()->page_size);
        sisl::io_blob_safe data(page, 512);
        std::memset(data.bytes(), 'a', page);
        auto const w = homeblocks::detail::sync_get(homeblocks::async_write(
            *vol, hdr, 0 /* dlsn */, 0, page, sisl::sg_list{.size = page, .iovs = {iovec{data.bytes(), page}}}));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());

    if (me() != 0) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        auto const timeout_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
        HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_raft_propose_timeout_ms = 0; });
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        std::weak_ptr< CraftReplDev > const dev = (*vol)->craft_dev_ref();
        std::weak_ptr< volume > const watched = *vol;
        // The request holds the volume until it ends: no handle outlives the replica's removal.
        auto resolved = std::async(std::launch::async, [vol = std::move(*vol), hdr]() mutable {
            auto r = homeblocks::detail::sync_get(homeblocks::request_resolution(vol, hdr, 0 /* upto */));
            vol.reset();
            return r;
        });
        EXPECT_TRUE(wait_until([&watched] {
            auto const v = watched.lock();
            return v && v->num_outstanding_reqs() > 0;
        }));
        std::this_thread::sleep_for(std::chrono::seconds{1}); // it waits on its proposal by now
        auto const appended = group(id)->get_last_append_lsn();
        auto deleting =
            std::async(std::launch::async, [&id] { return homeblocks::detail::sync_get(hb()->remove_volume(id)); });
        EXPECT_TRUE(wait_until([&id, appended] {
            auto const rd = group(id);
            return rd && rd->get_last_append_lsn() > appended;
        })); // proposed: the delete waits on its commit now

        auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
        EXPECT_TRUE(purged) << purged.error().message();
        bool const deleted_in_time = deleting.wait_for(std::chrono::seconds{30}) == std::future_status::ready;
        EXPECT_TRUE(deleted_in_time) << "the delete waited on a group this member left";
        bool const resolved_in_time = resolved.wait_for(std::chrono::seconds{30}) == std::future_status::ready;
        EXPECT_TRUE(resolved_in_time) << "the request held the replica's removal";
        if (!resolved_in_time) { // what the removal should have done: it ends now
            if (auto const d = dev.lock()) { d->stop_proposing(); }
        }
        EXPECT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
        EXPECT_TRUE(wait_until([&id] { return group(id) == nullptr; }));
        if (!deleted_in_time) { // only a shutdown ends it now
            auto stopped = std::async(std::launch::async, [] { g_helper->stop(); });
            RELEASE_ASSERT(stopped.wait_for(std::chrono::seconds{30}) == std::future_status::ready,
                           "the shutdown waited on a delete without a deadline");
            g_helper->start();
        }
        HB_SETTINGS_FACTORY().modifiable_settings(
            [timeout_ms](auto& s) { s.craft_raft_propose_timeout_ms = timeout_ms; });
        auto const deleted = deleting.get();
        auto const r = resolved.get();
        ASSERT_FALSE(deleted);
        EXPECT_EQ(deleted.error(), make_error_condition(volume_error::UNKNOWN_VOLUME)) << deleted.error().message();
        ASSERT_FALSE(r);
        EXPECT_EQ(r.error(), std::make_error_condition(std::errc::timed_out)) << r.error().message();
    }
    ASSERT_TRUE(sync());

    // The members that were down still hold the group, without member 0: they purge their copies.
    if (me() != 0) {
        g_helper->start();
        auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
        EXPECT_TRUE(purged) << purged.error().message();
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

#ifdef _PRERELEASE
// A restarting member holds what its group commits until its device has recovered, then applies it in log order: here
// a login committed while it was down, which it gets when it rejoins, during a reattach held for 10 seconds.
TEST_F(CraftVolumeMultiTest, EntriesCommittedBeforeTheReattachAreHeld) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(6);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(6)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());

    if (me() == 1) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        auto const proposer = make_homestore_raft_proposer(rd, member_id(0));
        CraftEntryHeader hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        g_helper->set_retval_flip("craft_reattach_delay_ms", 10000 /* ms */, 1000 /* every volume */);
        g_helper->start();
        g_helper->remove_flip("craft_reattach_delay_ms");
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_NE((*vol)->craft_dev(), nullptr) << "init returned before the reattach";
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        EXPECT_EQ((*vol)->craft_dev()->client_token(), 42u);
    }
    ASSERT_TRUE(sync());
}

// A faulted replica can't serve its partition: leading, it would fail every resolution while the other members refuse
// them as not the leader. Its member hands leadership to one that can. Last: a member restarted after it would find
// the partition faulted for good.
TEST_F(CraftVolumeMultiTest, AMemberWhoseReplicaFaultsHandsLeadershipOff) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(9);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(9)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const rd = group(id);
        EXPECT_TRUE(wait_until([&rd] {
            if (!rd->is_leader() && !rd->get_leader_id().is_nil()) {
                (void)homeblocks::detail::sync_get(rd->become_leader());
            }
            return rd->is_leader();
        }));
        auto const handed_off = g_helper->leaderships_handed_off();
        (*hb()->get_volume(id))->craft_dev()->fault_for_test();
        EXPECT_TRUE(wait_until([handed_off] { return g_helper->leaderships_handed_off() > handed_off; }));
    }
    EXPECT_TRUE(wait_until([&id] {
        auto const leader = group(id)->get_leader_id();
        return !leader.is_nil() && leader != member_id(1);
    }));
    ASSERT_TRUE(sync());
}
#endif

// So does one whose volume fault containment took offline, though its device is healthy: the CRAFT API refuses the
// volume's every op. Back online, the volume serves again.
TEST_F(CraftVolumeMultiTest, AMemberWhoseVolumeGoesOfflineHandsLeadershipOff) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(11);
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(11)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        return vol && (*vol)->craft_dev() != nullptr;
    }));
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const rd = group(id);
        EXPECT_TRUE(wait_until([&rd] {
            if (!rd->is_leader() && !rd->get_leader_id().is_nil()) {
                (void)homeblocks::detail::sync_get(rd->become_leader());
            }
            return rd->is_leader();
        }));
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        auto vol = *hb()->get_volume(id);
        auto const handed_off = g_helper->leaderships_handed_off();
        impl->fault_containment(vol, "test");
        EXPECT_TRUE(wait_until([handed_off] { return g_helper->leaderships_handed_off() > handed_off; }));
        impl->exit_fc(vol);
        EXPECT_TRUE(vol->serves_craft());
    }
    EXPECT_TRUE(wait_until([&id] {
        auto const leader = group(id)->get_leader_id();
        return !leader.is_nil() && leader != member_id(1);
    }));
    ASSERT_TRUE(sync());
}

// A hand-off is forgotten with its group: the volume, created again within the backoff, gets a new group, whose leader
// hands off at once if it can't serve.
TEST_F(CraftVolumeMultiTest, AHandOffIsForgottenWithItsGroup) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(12);
    auto const backoff = HB_DYNAMIC_CONFIG(craft_leadership_handoff_backoff_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_leadership_handoff_backoff_ms = 600'000; });
    // nuraft_mesg keeps a member's leader flag for a group id once the group is gone (create_group doesn't reset it):
    // the member that led the group would take the next one's election as won at once, and fail to form it. So the
    // volume is created again on the member that neither led the group nor handed off.
    bool creates = me() == 0;
    for (int created = 0; created < 2; ++created) {
        if (creates) {
            auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(12)));
            ASSERT_TRUE(vol) << vol.error().message();
        }
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr;
        }));
        ASSERT_TRUE(sync());

        if (me() == 1) {
            auto const rd = group(id);
            EXPECT_TRUE(wait_until([&rd] {
                if (!rd->is_leader() && !rd->get_leader_id().is_nil()) {
                    (void)homeblocks::detail::sync_get(rd->become_leader());
                }
                return rd->is_leader();
            }));
            auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
            auto vol = *hb()->get_volume(id);
            auto const handed_off = g_helper->leaderships_handed_off();
            impl->fault_containment(vol, "test");
            EXPECT_TRUE(wait_until([handed_off] { return g_helper->leaderships_handed_off() > handed_off; }))
                << "created " << created + 1 << " times";
            impl->exit_fc(vol);
        }
        EXPECT_TRUE(wait_until([&id] {
            auto const leader = group(id)->get_leader_id();
            return !leader.is_nil() && leader != member_id(1);
        }));
        ASSERT_TRUE(sync());

        bool const leads = group(id)->is_leader();
        if (leads) { ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id))); }
        creates = me() != 1 && !leads;
        EXPECT_TRUE(wait_until([&id] { return group(id) == nullptr && !hb()->get_volume(id); }));
        ASSERT_TRUE(sync());
    }
    HB_SETTINGS_FACTORY().modifiable_settings([backoff](auto& s) { s.craft_leadership_handoff_backoff_ms = backoff; });
}

// Replica 0 starts the other members: this binary again, with their own --replica_num, the shared memory, and a
// settings directory each (they rewrite their settings files at startup).
static std::vector< pid_t > start_members(std::vector< std::string > const& args, std::string const& shm_name) {
    std::vector< pid_t > pids;
    for (uint32_t i = 1; i < num_members(); ++i) {
        std::vector< std::string > child_args;
        for (auto const& a : args) {
            if (!a.starts_with("--replica_num") && !a.starts_with("--shm_name") && !a.starts_with("--config_path")) {
                child_args.push_back(a);
            }
        }
        child_args.push_back(fmt::format("--replica_num={}", i));
        child_args.push_back(fmt::format("--shm_name={}", shm_name));
        if (SISL_OPTIONS.count("config_path")) {
            child_args.push_back(
                fmt::format("--config_path={}_{}", SISL_OPTIONS["config_path"].as< std::string >(), i));
        }

        std::vector< char* > argv;
        for (auto& a : child_args) {
            argv.push_back(a.data());
        }
        argv.push_back(nullptr);
        pid_t pid;
        RELEASE_ASSERT_EQ(posix_spawnp(&pid, argv[0], nullptr, nullptr, argv.data(), environ), 0,
                          "failed to start member {}", i);
        pids.push_back(pid);
    }
    return pids;
}

// An expose on a follower reaches the leader and returns once it has applied on that follower; every member applies it.
TEST_F(CraftVolumeMultiTest, AnExposeOnAFollowerReturnsOnceApplied) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(16);
    exposure_client const client{.name = "10.9.8.7", .addr = "10.9.8.7"};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(16)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());

    if (me() == 0) {
        uint32_t follower = 0;
        while (member_id(follower) == group(id)->get_leader_id()) {
            ++follower;
        }
        g_barrier->publish(follower);
    }
    ASSERT_TRUE(sync());

    if (me() == static_cast< uint32_t >(g_barrier->published())) {
        ASSERT_FALSE(group(id)->is_leader());
        auto const s = homeblocks::detail::sync_get(hb()->expose_volume(id, client));
        ASSERT_TRUE(s) << s.error().message();
        EXPECT_EQ(s->client, client);
        EXPECT_EQ(hb()->get_exposure(id), *s) << "the expose returned before its apply here";
    }
    EXPECT_TRUE(wait_until([&] {
        auto const s = hb()->get_exposure(id);
        return s && s->client == client;
    }));
    ASSERT_TRUE(sync());
}

// Every member gets its exposure back from its record and the log after a restart of the whole group.
TEST_F(CraftVolumeMultiTest, AnExposureSurvivesRestartOfEveryMember) {
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(17);
    exposure_client const client{.name = "10.9.8.7", .addr = "10.9.8.7"};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(17)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());
    if (me() == 0) { ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client))); }
    ASSERT_TRUE(wait_until([&] {
        auto const s = hb()->get_exposure(id);
        return s && s->client == client;
    }));
    auto const before = hb()->get_exposure(id);
    ASSERT_TRUE(sync()); // every member has applied it before any restarts

    g_helper->restart();
    ASSERT_TRUE(sync());

    ASSERT_TRUE(wait_until([&id] { return hb()->get_exposure(id).has_value(); }));
    EXPECT_EQ(hb()->get_exposure(id), before);
    ASSERT_TRUE(sync());
}

// Every member hears of its replica as it applies the create, and publishes its endpoint for an expose.
TEST_F(CraftVolumeMultiTest, EveryMemberPublishesItsEndpoint) {
    auto const handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(18);
    exposure_client const client{.name = "10.9.8.7", .addr = "10.9.8.7"};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(18)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());
    if (me() == 0) { ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client))); }
    EXPECT_TRUE(wait_until([&] {
        auto const s = hb()->get_exposure(id);
        return s && s->endpoints.size() == num_members();
    }));
    ASSERT_TRUE(sync());
    hb()->set_craft_handler(nullptr);
    // Deleted, so the tests after this one have its chunks: the suite's devices hold only so many volumes.
    if (me() == 0) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    ASSERT_TRUE(sync());
}

// A member that missed an expose catches up through a snapshot past the compaction of the exposure's entries. The
// snapshot carries the donor's exposure: the member adopts it, and once its install completes it publishes its own
// endpoint, so every member ends with all three. Without it, the member would have no exposure: no auth for the
// client, and no endpoint for it to reach.
TEST_F(CraftVolumeMultiTest, AMemberBehindTheCompactionGetsTheExposureFromTheSnapshot) {
    struct restore_snapshot_serving {
        bool was{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        ~restore_snapshot_serving() {
            HB_SETTINGS_FACTORY().modifiable_settings([w = was](auto& s) { s.craft_snapshot_enabled = w; });
            hb()->set_craft_handler(nullptr);
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_snapshot_enabled = true; });
    auto handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(42);
    exposure_client const client{.name = "10.9.8.6", .addr = "10.9.8.6"};
    if (me() == 0) {
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(vol_info(42)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    ASSERT_TRUE(wait_until([&id] {
        auto vol = hb()->get_volume(id);
        auto rd = group(id);
        return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
    }));
    ASSERT_TRUE(sync());
    if (me() == 2) { g_helper->stop(); }
    ASSERT_TRUE(sync());

    // While member 2 is down: the expose, both other members' endpoints, then entries past them and a compaction.
    if (me() != 2) {
        if (me() == 0) { ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client))); }
        ASSERT_TRUE(wait_until([&id] {
            auto const s = hb()->get_exposure(id);
            return s && s->endpoints.size() == 2;
        }));
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        auto const proposer = make_homestore_raft_proposer(rd, member_id(0));
        for (uint64_t i = 1; i <= 10; ++i) {
            CraftEntryHeader hdr{CraftEntryType::InternalLogin};
            auto login = login_key(i /* client_token */, i /* term */);
            auto const st = homeblocks::detail::sync_get(
                proposer->propose(sisl::blob{reinterpret_cast< uint8_t* >(&hdr), sizeof(hdr)}, as_blob(login)));
            ASSERT_TRUE(st) << st.error().message();
        }
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        g_barrier->publish(rd->get_last_commit_lsn());
    }
    ASSERT_TRUE(sync());

    if (me() == 2) {
        g_helper->start();
        handler = std::make_shared< test_common::FakeExposureHandler >();
        hb()->set_craft_handler(handler);
        EXPECT_TRUE(wait_until([&id] { return group(id)->get_last_commit_lsn() >= g_barrier->published(); }))
            << "caught up past the compaction";
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return !(*vol)->craft_dev()->snapshot_installing(); }));
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_installs), 0) << "it came through a snapshot";
    }
    // Every member ends with the three endpoints, member 2's among them, for the client exposed while it was down.
    EXPECT_TRUE(wait_until([&id, &client] {
        auto const s = hb()->get_exposure(id);
        return s && s->exposed() && s->client == client && s->endpoints.size() == num_members() &&
            s->endpoints.contains(member_id(2));
    }));
    ASSERT_TRUE(sync());
    if (me() == 2) {
        // The frontend heard of the exposure, so the client's credentials authenticate here.
        auto const changes = handler->changes(id);
        ASSERT_FALSE(changes.empty());
        EXPECT_EQ(changes.back().client, client);
        // And it stays across a restart: the adopted exposure was written to its record.
        auto const s = hb()->get_exposure(id);
        g_helper->restart();
        ASSERT_TRUE(wait_until([&id] { return hb()->get_exposure(id).has_value(); }));
        EXPECT_EQ(hb()->get_exposure(id), s);
    }
    ASSERT_TRUE(sync());
    // Deleted, so the tests after this one have its chunks. Member 2 has just restarted: the delete may commit and its
    // peers leave the group before it is back in it, and a member that missed the delete keeps its copy until purged
    // (AMemberThatMissedTheDeletePurgesItsCopy).
    if (me() == 0) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (me() != 2) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
    if (me() == 2 && (hb()->get_volume(id) || group(id) != nullptr)) {
        (void)homeblocks::detail::sync_get(hb()->purge_volume(id)); // gone meanwhile, if the delete came after all
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

// Case 7, a partition move. Members 0, 1 and 2 hold the partition, member 3 none; the client has written to all three
// and the group committed it. Member 1 is asked to replace member 0 (the leader) with member 3, as OM asks a member
// that stays, and asked again until it answers OK, as OM resends. Member 3 joins empty: it applies the CreateVolume,
// which doesn't list it, from the log, and is a joiner, its lack of a slot no evidence, until it holds every slot below
// the client's first write to it. Member 0 leaves, its replica and its endpoint gone. The client then writes to the
// new set, member 3 catches up through a Sync, and serves every slot.
//
// Runs with a fourth member only (CraftVolumeMultiReplaceTest).
TEST_F(CraftVolumeMultiTest, AReplaceMovesAPartitionsMember) {
    if (num_members() != 4) { GTEST_SKIP() << "needs a fourth member, as CraftVolumeMultiReplaceTest runs it"; }
    auto handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    struct restore {
        ~restore() { hb()->set_craft_handler(nullptr); }
    } const restore_handler;
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(50);
    auto const out = member_id(0);
    auto const in = member_id(3);
    bool const holder = me() <= 2; // holds the partition before the move
    bool const after = me() >= 1;  // holds it after
    if (me() == 0) {
        auto info = vol_info(50);
        info.members.pop_back(); // members 0, 1 and 2
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    if (holder) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            auto rd = group(id);
            return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
        }));
    }
    ASSERT_TRUE(sync());

    // A session, an exposure with the three endpoints, and slots the client wrote to all three, committed.
    constexpr int64_t k_slots = 16;
    constexpr int64_t k_w = k_slots - 1;
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 7; };
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    exposure_client const client{.name = "10.9.8.5", .addr = "10.9.8.5"};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(42 /* client_token */, 7 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client)));
    }
    if (holder) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        for (int64_t k = 0; k < k_slots; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
        EXPECT_TRUE(wait_until([&id] {
            auto const s = hb()->get_exposure(id);
            return s && s->endpoints.size() == 3;
        }));
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
    }
    ASSERT_TRUE(sync());

    // The move, asked of member 1 until it answers OK. Its first answer is that it started: member 1 takes leadership
    // from member 0 to start it, and HomeStore completes it once member 3 has caught up on the RAFT log.
    if (me() == 1) {
        // A member already in the group can't take another's place: HomeStore would accept it and leave two members.
        auto const existing = homeblocks::detail::sync_get(hb()->replace_member(id, out, member_id(2)));
        ASSERT_FALSE(existing);
        EXPECT_EQ(existing.error(), std::errc::invalid_argument);
        EXPECT_EQ(group(id)->get_replication_quorum().size(), 3u) << "nothing changed";
        bool started = false;
        auto const asked = wait_until([&] {
            auto const st = homeblocks::detail::sync_get(hb()->replace_member(id, out, in));
            if (!st && st.error() == std::errc::operation_in_progress) started = true;
            if (!st) LOGINFO("replace_member: {}", st.error().message());
            return st.has_value();
        });
        ASSERT_TRUE(asked) << "the move never completed";
        EXPECT_TRUE(started) << "the first answer is that it started";
        auto const members = group(id)->get_replication_quorum();
        EXPECT_EQ(std::ranges::find(members, out), members.end()) << "member 0 left";
        EXPECT_NE(std::ranges::find(members, in), members.end()) << "member 3 joined";
        // Asked again, as a resend after a lost reply: OK, on any member.
        EXPECT_TRUE(homeblocks::detail::sync_get(hb()->replace_member(id, out, in)));
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }))
            << "the member that left keeps its replica";
    }
    if (me() == 3) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr && !(*vol)->craft_dev()->snapshot_installing();
        }));
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE((*vol)->craft_dev()->pending_joiner()) << "the client hasn't written here yet";
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; })) << "the session";
    }
    ASSERT_TRUE(sync());

    // The members left drop member 0's endpoint, and member 3 publishes its own.
    if (after) {
        EXPECT_TRUE(wait_until([&id, &out, &in, &client] {
            auto const s = hb()->get_exposure(id);
            return s && s->client == client && s->endpoints.size() == 3 && !s->endpoints.contains(out) &&
                s->endpoints.contains(in);
        }));
    }
    ASSERT_TRUE(sync());

    // The client swaps member 3 in at J = k_w, tells it so, and writes to the new set; a Sync then has member 3 fetch
    // everything up to J.
    constexpr int64_t k_next = k_slots;
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        auto const swapped = homeblocks::detail::sync_get(homeblocks::swap_point(*vol, hdr, k_w));
        ASSERT_TRUE(swapped) << swapped.error().message();
        EXPECT_EQ((*vol)->craft_dev()->first_target(), k_w + 1);
        // Pending until it holds every slot up to J; a Sync may already have caught it up that far. commit_lsn only
        // rises, so it is read second.
        auto const pending = (*vol)->craft_dev()->pending_joiner();
        EXPECT_TRUE(pending || (*vol)->craft_dev()->commit_lsn() >= k_w) << "settled before holding the slots up to J";
    }
    if (after) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const w = write_slot(*vol, hdr, k_next, page_of(k_next));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_next));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_next);
        EXPECT_TRUE(res->empty_slots.empty()) << "nothing the client wrote is voided";
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() >= k_next; }))
            << "caught up through its peers";
        EXPECT_FALSE((*vol)->craft_dev()->pending_joiner()) << "it holds every slot up to the swap point";
        craft::client_hdr const read_hdr{7 /* term */, k_next /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k <= k_next; ++k) {
            EXPECT_TRUE(reads_back(*vol, read_hdr, k_next, k, page_of(k))) << "slot " << k;
        }
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (after) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

// Case 7 after the journals reclaimed (resync-plan step 1). The client's slots are committed set-wide, so each journal
// reclaims them; replaying the log from CreateVolume, a member the move adds would apply Syncs naming slots no journal
// has. The member asked to move compacts its RAFT log past the reclaim before it adds member 3 (answering
// operation_in_progress until then), so nuraft sends member 3 a snapshot: it installs it, then catches up and serves
// every slot, the reclaimed ones included.
//
// Runs with a fourth member only (CraftVolumeMultiReplaceTest).
TEST_F(CraftVolumeMultiTest, AJoinerAfterTheReclaimGetsASnapshot) {
    if (num_members() != 4) { GTEST_SKIP() << "needs a fourth member, as CraftVolumeMultiReplaceTest runs it"; }
    // On, on every member, and back as they were on every way out. Batches of 1 MiB in regions of 2 MiB, as above.
    struct restore_settings {
        bool snapshots{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        bool compaction{HB_DYNAMIC_CONFIG(craft_log_compaction_enabled)};
        uint32_t interval_s{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
        ~restore_settings() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = snapshots;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
                s.craft_log_compaction_enabled = compaction;
                s.craft_log_compaction_interval_s = interval_s;
            });
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
        s.craft_log_compaction_enabled = true;
        s.craft_log_compaction_interval_s = 1;
    });
    auto handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    struct restore {
        ~restore() { hb()->set_craft_handler(nullptr); }
    } const restore_handler;
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(52);
    auto const out = member_id(0);
    auto const in = member_id(3);
    bool const holder = me() <= 2; // holds the partition before the move
    bool const after = me() >= 1;  // holds it after
    if (me() == 0) {
        auto info = vol_info(52);
        info.members.pop_back(); // members 0, 1 and 2
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    if (holder) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            auto rd = group(id);
            return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
        }));
    }
    ASSERT_TRUE(sync());

    // A session and slots the client wrote to all three, committed set-wide, then reclaimed.
    constexpr int64_t k_w = 199;
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 1000; }; // regions apart
    craft::client_hdr const hdr{9 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    exposure_client const client{.name = "10.9.8.6", .addr = "10.9.8.6"};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(52 /* client_token */, 9 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client)));
    }
    if (holder) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 9; }));
        for (int64_t k = 0; k <= k_w; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
    }
    ASSERT_TRUE(sync());
    // The client's next write tells each member that every member committed them (all_committed_lsn, the reclaim's
    // floor without the cap); the commit crosses the checkpoint interval, so each member reclaims them.
    constexpr int64_t k_j = k_w + 1; // the client's last write to the old set
    craft::client_hdr const committed_hdr{9 /* term */, k_w /* commit_lsn */, k_w /* all_committed_lsn */};
    if (holder) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_hdr, k_j, page_of(k_j));
        ASSERT_TRUE(w) << w.error().message();
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= 0; }))
            << "every member committed the slots: the journals reclaim them";
        LOGINFO("member {} reclaimed through {}", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());

    // The move, asked of member 1 until it answers OK.
    if (me() == 1) {
        auto const asked = wait_until([&] {
            auto const st = homeblocks::detail::sync_get(hb()->replace_member(id, out, in));
            if (!st) LOGINFO("replace_member: {}", st.error().message());
            return st.has_value();
        });
        ASSERT_TRUE(asked) << "the move never completed";
        auto const members = group(id)->get_replication_quorum();
        EXPECT_EQ(std::ranges::find(members, out), members.end()) << "member 0 left";
        EXPECT_NE(std::ranges::find(members, in), members.end()) << "member 3 joined";
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }))
            << "the member that left keeps its replica";
    }
    if (me() == 3) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr && !(*vol)->craft_dev()->snapshot_installing();
        }));
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_installs), 0) << "it came through a snapshot";
        EXPECT_TRUE(wait_until([&id] { return (*hb()->get_volume(id))->craft_dev()->term() == 9; })) << "the session";
    }
    ASSERT_TRUE(sync());
    if (after) {
        EXPECT_TRUE(wait_until([&id, &out, &in, &client] {
            auto const s = hb()->get_exposure(id);
            return s && s->client == client && s->endpoints.size() == 3 && !s->endpoints.contains(out) &&
                s->endpoints.contains(in);
        }));
    }
    ASSERT_TRUE(sync());

    // The client swaps member 3 in at J = k_j and writes to the new set; member 3 then serves every slot.
    constexpr int64_t k_next = k_j + 1;
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        auto const swapped = homeblocks::detail::sync_get(homeblocks::swap_point(*vol, hdr, k_j));
        ASSERT_TRUE(swapped) << swapped.error().message();
    }
    if (after) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        auto const w = write_slot(*vol, hdr, k_next, page_of(k_next));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_next));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_next);
        EXPECT_TRUE(res->empty_slots.empty()) << "nothing the client wrote is voided";
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() >= k_next; }))
            << "caught up, the reclaimed slots through the snapshot";
        EXPECT_FALSE((*vol)->craft_dev()->pending_joiner()) << "it holds every slot up to the swap point";
        craft::client_hdr const read_hdr{9 /* term */, k_next /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k <= k_next; ++k) {
            EXPECT_TRUE(reads_back(*vol, read_hdr, k_next, k, page_of(k))) << "slot " << k;
        }
    }
    ASSERT_TRUE(sync());

    // The move back, asked of member 2, a follower: it takes the leadership, compacts its own log and adds member 0,
    // which gets a snapshot too. No answer is NO_QUORUM: a leader this call elected waits for its peers.
    if (me() == 2) {
        bool no_quorum = false;
        auto const asked = wait_until([&] {
            auto const st = homeblocks::detail::sync_get(hb()->replace_member(id, in, out));
            if (!st) {
                LOGINFO("replace_member back: {}", st.error().message());
                no_quorum |= st.error() == craft::make_error_condition(craft::craft_error::NO_QUORUM);
            }
            return st.has_value();
        });
        ASSERT_TRUE(asked) << "the move back never completed";
        EXPECT_FALSE(no_quorum);
        auto const members = group(id)->get_replication_quorum();
        EXPECT_NE(std::ranges::find(members, out), members.end()) << "member 0 is back";
        EXPECT_EQ(std::ranges::find(members, in), members.end()) << "member 3 left";
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr && !(*vol)->craft_dev()->snapshot_installing() &&
                (*vol)->craft_dev()->commit_lsn() >= k_next;
        })) << "member 0 caught up through a snapshot";
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        craft::client_hdr const read_hdr{9 /* term */, k_next /* commit_lsn */, -1 /* all_committed_lsn */};
        for (int64_t k = 0; k <= k_next; ++k) {
            EXPECT_TRUE(reads_back(*vol, read_hdr, k_next, k, page_of(k))) << "slot " << k;
        }
    }
    if (me() == 3) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }))
            << "member 3 left: its replica goes";
    }
    ASSERT_TRUE(sync());

    if (me() == 2) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (me() <= 2) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

#ifdef _PRERELEASE
// C2 (docs/craft/resync-plan.md): a member current on the RAFT log but behind on data gets no snapshot, so its
// transfer's pin must hold every donor's journal until it has every slot. A move's joiner is such a member from the
// end of its transfer until the client swaps it in: the client's all_committed_lsn counts only the members it writes
// to, so without the pin the donors reclaim slots the joiner hasn't fetched, and a joiner whose catch-up lags past a
// checkpoint is left holding Syncs that name slots no journal has. The joiner reports itself receiving until it
// reaches the client's swap point (RsCommitLsnReply::snapshot_receiving), and the pin round holds the pin until then.
TEST_F(CraftVolumeMultiTest, AJoinerKeepsItsTransfersPinUntilTheClientSwapsItIn) {
    if (num_members() != 4) { GTEST_SKIP() << "needs a fourth member, as CraftVolumeMultiReplaceTest runs it"; }
    // On, on every member, and back as they were on every way out. Batches of 1 MiB in regions of 2 MiB, as above.
    struct restore_settings {
        bool snapshots{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        bool compaction{HB_DYNAMIC_CONFIG(craft_log_compaction_enabled)};
        uint32_t interval_s{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
        ~restore_settings() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = snapshots;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
                s.craft_log_compaction_enabled = compaction;
                s.craft_log_compaction_interval_s = interval_s;
            });
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
        s.craft_log_compaction_enabled = true;
        s.craft_log_compaction_interval_s = 1;
    });
    auto handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    struct restore {
        ~restore() { hb()->set_craft_handler(nullptr); }
    } const restore_handler;
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(53);
    auto const out = member_id(0);
    auto const in = member_id(3);
    bool const holder = me() <= 2; // holds the partition before the move
    bool const after = me() >= 1;  // holds it after
    if (me() == 0) {
        auto info = vol_info(53);
        info.members.pop_back(); // members 0, 1 and 2
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    if (holder) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            auto rd = group(id);
            return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
        }));
    }
    ASSERT_TRUE(sync());

    // A session and slots the client wrote to all three, committed set-wide, then reclaimed.
    constexpr int64_t k_w = 199;
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 1000; }; // regions apart
    craft::client_hdr const hdr{9 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    exposure_client const client{.name = "10.9.8.6", .addr = "10.9.8.6"};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(53 /* client_token */, 9 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client)));
    }
    if (holder) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 9; }));
        for (int64_t k = 0; k <= k_w; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
    }
    ASSERT_TRUE(sync());
    // The client's next write tells each member that every member committed them (all_committed_lsn, the reclaim's
    // floor without the cap); the commit crosses the checkpoint interval, so each member reclaims them.
    constexpr int64_t k_j = k_w + 1; // the client's last write to the old set
    craft::client_hdr const committed_hdr{9 /* term */, k_w /* commit_lsn */, k_w /* all_committed_lsn */};
    if (holder) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_hdr, k_j, page_of(k_j));
        ASSERT_TRUE(w) << w.error().message();
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= 0; }))
            << "every member committed the slots: the journals reclaim them";
        LOGINFO("member {} reclaimed through {}", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());

    // The move, asked of member 1 until it answers OK.
    if (me() == 1) {
        auto const asked = wait_until([&] {
            auto const st = homeblocks::detail::sync_get(hb()->replace_member(id, out, in));
            if (!st) LOGINFO("replace_member: {}", st.error().message());
            return st.has_value();
        });
        ASSERT_TRUE(asked) << "the move never completed";
        auto const members = group(id)->get_replication_quorum();
        EXPECT_EQ(std::ranges::find(members, out), members.end()) << "member 0 left";
        EXPECT_NE(std::ranges::find(members, in), members.end()) << "member 3 joined";
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }))
            << "the member that left keeps its replica";
    }
    if (me() == 3) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr && !(*vol)->craft_dev()->snapshot_installing();
        }));
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_installs), 0) << "it came through a snapshot";
        EXPECT_TRUE(wait_until([&id] { return (*hb()->get_volume(id))->craft_dev()->term() == 9; })) << "the session";
    }
    ASSERT_TRUE(sync());
    if (after) {
        EXPECT_TRUE(wait_until([&id, &out, &in, &client] {
            auto const s = hb()->get_exposure(id);
            return s && s->client == client && s->endpoints.size() == 3 && !s->endpoints.contains(out) &&
                s->endpoints.contains(in);
        }));
    }
    ASSERT_TRUE(sync());

    // Member 3 holds a snapshot through the Sync at k_w, and the client hasn't swapped it in: its all_committed_lsn
    // counts members 1 and 2 only. Member 3 first catches up past its snapshot; then it starts no catch-up
    // (test_hold_catch_up, as if its fetches failed) while the client writes slots to members 1 and 2, the leader
    // commits a Sync naming them (member 3 applies it), and the next write tells 1 and 2 every member committed them.
    // The transfer's pin keeps them all the same. Nothing here is read back: the slots wrap within the volume.
    auto const probe_page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k % 250) * 1000; };
    // Whether a donor still holds the transfer's pin, and how far it reclaimed: never past W.
    auto const held = [](CraftReplDev& dev) {
        auto const pins = dev.retain_pins();
        return !pins.empty() &&
            std::ranges::all_of(pins, [&dev](auto const& p) { return dev.reclaimed_upto() <= p.w; });
    };
    constexpr int64_t k_mid = k_j + 150; // past the checkpoint interval (128), so the reclaim would move
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        for (int64_t k = k_j + 1; k <= k_mid; ++k) {
            auto const w = write_slot(*vol, hdr, k, probe_page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_mid));
        ASSERT_TRUE(res) << res.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() >= k_mid; }))
            << "member 3 caught up past its snapshot";
        EXPECT_TRUE((*vol)->craft_dev()->pending_joiner()) << "not swapped in yet";
        LOGINFO("C2: member 3 caught up to {}", (*vol)->craft_dev()->commit_lsn());
    }
    ASSERT_TRUE(sync());
    // Before the fix the leader released the pin here, once it saw member 3 past W_hi (checked every 2 s), and this
    // write let members 1 and 2 reclaim past W.
    craft::client_hdr const committed_mid{9 /* term */, k_mid /* commit_lsn */, k_mid /* all_committed_lsn */};
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_mid, k_mid + 1, probe_page_of(k_mid + 1));
        ASSERT_TRUE(w) << w.error().message();
        std::this_thread::sleep_for(std::chrono::seconds(6)); // three turns of the pin round
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(held(*dev)) << "the pin holds for the joiner: reclaimed through " << dev->reclaimed_upto();
        LOGINFO("C2: member {} reclaimed through {} (pin held)", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());

    constexpr int64_t k_hi = k_mid + 150;
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        (*vol)->craft_dev()->test_hold_catch_up.store(true);
        LOGINFO("C2: member 3 holds its catch-up at commit {}", (*vol)->craft_dev()->commit_lsn());
    }
    ASSERT_TRUE(sync());
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        for (int64_t k = k_mid + 2; k <= k_hi; ++k) {
            auto const w = write_slot(*vol, hdr, k, probe_page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_hi));
        ASSERT_TRUE(res) << res.error().message();
        LOGINFO("C2: resolved through {}", res->resolved_upto);
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->durable_state().sync_watermark >= k_hi; }))
            << "member 3 applied the Sync";
        LOGINFO("C2: member 3 commit {} sync watermark {}", (*vol)->craft_dev()->commit_lsn(),
                (*vol)->craft_dev()->durable_state().sync_watermark);
    }
    craft::client_hdr const committed_hi{9 /* term */, k_hi /* commit_lsn */, k_hi /* all_committed_lsn */};
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_hi, k_hi + 1, probe_page_of(k_hi + 1));
        ASSERT_TRUE(w) << w.error().message();
        std::this_thread::sleep_for(std::chrono::seconds(6));
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(held(*dev)) << "members 1 and 2 keep what member 3 lacks: reclaimed through "
                                << dev->reclaimed_upto();
        LOGINFO("C2: member {} reclaimed through {} (pin held)", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        (*vol)->craft_dev()->test_hold_catch_up.store(false);
        LOGINFO("C2: member 3 catches up again");
    }
    ASSERT_TRUE(sync());
    // Another Sync starts member 3's catch-up, and the donors still hold every slot it lacks.
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, committed_hi, k_hi + 1));
        ASSERT_TRUE(res) << res.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        auto const caught_up = wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() >= k_hi + 1; });
        auto const m = (*vol)->craft_dev()->metrics_sample();
        LOGINFO("C2 RESULT: caught_up={} commit={} sync_watermark={} missing={} catch_up_reclaimed_below={} "
                "pending_joiner={}",
                caught_up, m.commit_lsn, (*vol)->craft_dev()->durable_state().sync_watermark, m.missing_slots,
                m.catch_up_reclaimed_below, (*vol)->craft_dev()->pending_joiner());
        EXPECT_TRUE(caught_up) << "member 3 is left behind on data";
        EXPECT_EQ(m.catch_up_reclaimed_below, -1) << "no slot it needed was reclaimed";
    }
    ASSERT_TRUE(sync());

    // The client swaps member 3 in at J = k_hi + 1 and writes to the new set: member 3 is no longer receiving, so the
    // leader releases the pin, and the donors reclaim past W.
    constexpr int64_t k_next = k_hi + 2;
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        auto const swapped = homeblocks::detail::sync_get(homeblocks::swap_point(*vol, hdr, k_hi + 1));
        ASSERT_TRUE(swapped) << swapped.error().message();
        EXPECT_FALSE((*vol)->craft_dev()->pending_joiner()) << "member 3 holds every slot through the swap point";
    }
    ASSERT_TRUE(sync());
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->retain_pins().empty(); })) << "the pin is released";
    }
    ASSERT_TRUE(sync());
    craft::client_hdr const committed_next{9 /* term */, k_hi + 1 /* commit_lsn */, k_hi + 1 /* all_committed_lsn */};
    if (after) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_next, k_next, probe_page_of(k_next));
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const dev = (*vol)->craft_dev();
        // Past W at least: the slots that reused a page (k % 250) wait for their superseded blocks to be freed, which
        // takes a persist and another write.
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() > k_w; }))
            << "the donors reclaim past W once the joiner is swapped in";
        LOGINFO("C2: member {} reclaimed through {} (pin released)", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (after) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

// C2, the cure (resync.md 4.9): a member current on the RAFT log but behind on data asks the leader for a snapshot.
// Here a move's joiner whose transfer's pin expired before the client swapped it in: the donors reclaim slots it
// hasn't fetched, and its catch-up, held past them, finds them in no journal.
TEST_F(CraftVolumeMultiTest, AMemberStrandedPastTheReclaimAsksForASnapshotAndGetsOne) {
    if (num_members() != 4) { GTEST_SKIP() << "needs a fourth member, as CraftVolumeMultiReplaceTest runs it"; }
    // On, on every member, and back as they were on every way out. Batches of 1 MiB in regions of 2 MiB, as above.
    struct restore_settings {
        bool snapshots{HB_DYNAMIC_CONFIG(craft_snapshot_enabled)};
        uint32_t batch_mb{HB_DYNAMIC_CONFIG(craft_snapshot_batch_mb)};
        uint32_t region_mb{HB_DYNAMIC_CONFIG(craft_snapshot_region_mb)};
        bool compaction{HB_DYNAMIC_CONFIG(craft_log_compaction_enabled)};
        uint32_t interval_s{HB_DYNAMIC_CONFIG(craft_log_compaction_interval_s)};
        uint32_t retain_s{HB_DYNAMIC_CONFIG(craft_retain_timeout_s)};
        ~restore_settings() {
            HB_SETTINGS_FACTORY().modifiable_settings([this](auto& s) {
                s.craft_snapshot_enabled = snapshots;
                s.craft_snapshot_batch_mb = batch_mb;
                s.craft_snapshot_region_mb = region_mb;
                s.craft_log_compaction_enabled = compaction;
                s.craft_log_compaction_interval_s = interval_s;
                s.craft_retain_timeout_s = retain_s;
            });
        }
    } const restore;
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_snapshot_enabled = true;
        s.craft_snapshot_batch_mb = 1;
        s.craft_snapshot_region_mb = 2;
        s.craft_log_compaction_enabled = true;
        s.craft_log_compaction_interval_s = 1;
    });
    auto handler = std::make_shared< test_common::FakeExposureHandler >();
    hb()->set_craft_handler(handler);
    struct restore {
        ~restore() { hb()->set_craft_handler(nullptr); }
    } const restore_handler;
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(54);
    auto const out = member_id(0);
    auto const in = member_id(3);
    bool const holder = me() <= 2; // holds the partition before the move
    bool const after = me() >= 1;  // holds it after
    if (me() == 0) {
        auto info = vol_info(54);
        info.members.pop_back(); // members 0, 1 and 2
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    if (holder) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            auto rd = group(id);
            return vol && (*vol)->craft_dev() != nullptr && rd && !rd->get_leader_id().is_nil();
        }));
    }
    ASSERT_TRUE(sync());

    // A session and slots the client wrote to all three, committed set-wide, then reclaimed.
    constexpr int64_t k_w = 199;
    auto const page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k) * 1000; }; // regions apart
    craft::client_hdr const hdr{9 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    exposure_client const client{.name = "10.9.8.6", .addr = "10.9.8.6"};
    if (me() == 0) {
        auto const rd = group(id);
        ASSERT_TRUE(rd->is_leader());
        CraftEntryHeader login_hdr{CraftEntryType::InternalLogin};
        auto login = login_key(54 /* client_token */, 9 /* term */);
        auto const st = homeblocks::detail::sync_get(
            make_homestore_raft_proposer(rd, member_id(0))
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&login_hdr), sizeof(login_hdr)}, as_blob(login)));
        ASSERT_TRUE(st) << st.error().message();
        ASSERT_TRUE(homeblocks::detail::sync_get(hb()->expose_volume(id, client)));
    }
    if (holder) {
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 9; }));
        for (int64_t k = 0; k <= k_w; ++k) {
            auto const w = write_slot(*vol, hdr, k, page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (me() == 0) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_w));
        ASSERT_TRUE(res) << res.error().message();
        EXPECT_EQ(res->resolved_upto, k_w);
    }
    ASSERT_TRUE(sync());
    // The client's next write tells each member that every member committed them (all_committed_lsn, the reclaim's
    // floor without the cap); the commit crosses the checkpoint interval, so each member reclaims them.
    constexpr int64_t k_j = k_w + 1; // the client's last write to the old set
    craft::client_hdr const committed_hdr{9 /* term */, k_w /* commit_lsn */, k_w /* all_committed_lsn */};
    if (holder) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_hdr, k_j, page_of(k_j));
        ASSERT_TRUE(w) << w.error().message();
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= 0; }))
            << "every member committed the slots: the journals reclaim them";
        LOGINFO("member {} reclaimed through {}", me(), dev->reclaimed_upto());
    }
    ASSERT_TRUE(sync());

    // The move, asked of member 1 until it answers OK.
    if (me() == 1) {
        auto const asked = wait_until([&] {
            auto const st = homeblocks::detail::sync_get(hb()->replace_member(id, out, in));
            if (!st) LOGINFO("replace_member: {}", st.error().message());
            return st.has_value();
        });
        ASSERT_TRUE(asked) << "the move never completed";
        auto const members = group(id)->get_replication_quorum();
        EXPECT_EQ(std::ranges::find(members, out), members.end()) << "member 0 left";
        EXPECT_NE(std::ranges::find(members, in), members.end()) << "member 3 joined";
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }))
            << "the member that left keeps its replica";
    }
    if (me() == 3) {
        ASSERT_TRUE(wait_until([&id] {
            auto vol = hb()->get_volume(id);
            return vol && (*vol)->craft_dev() != nullptr && !(*vol)->craft_dev()->snapshot_installing();
        }));
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_installs), 0) << "it came through a snapshot";
        EXPECT_TRUE(wait_until([&id] { return (*hb()->get_volume(id))->craft_dev()->term() == 9; })) << "the session";
    }
    ASSERT_TRUE(sync());
    if (after) {
        EXPECT_TRUE(wait_until([&id, &out, &in, &client] {
            auto const s = hb()->get_exposure(id);
            return s && s->client == client && s->endpoints.size() == 3 && !s->endpoints.contains(out) &&
                s->endpoints.contains(in);
        }));
    }
    ASSERT_TRUE(sync());

    // Member 3 holds a snapshot through the Sync at k_w, and the client hasn't swapped it in. It catches up past it;
    // then its transfer's pin expires (craft_retain_timeout_s, as after a leader change), so members 1 and 2 reclaim
    // what the client's all_committed_lsn, which counts only them, lets them. Member 3 starts no catch-up meanwhile
    // (test_hold_catch_up), and once it does, finds slots no journal holds: it asks the leader for a snapshot, the
    // leader takes one for it, and it catches up through it. Nothing here is read back: the slots wrap within the
    // volume.
    auto const probe_page_of = [](int64_t k) -> uint64_t { return static_cast< uint64_t >(k % 250) * 1000; };
    constexpr int64_t k_mid = k_j + 150; // past the checkpoint interval (128), so the reclaim moves
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        for (int64_t k = k_j + 1; k <= k_mid; ++k) {
            auto const w = write_slot(*vol, hdr, k, probe_page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_mid));
        ASSERT_TRUE(res) << res.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() >= k_mid; }))
            << "member 3 caught up past its snapshot";
    }
    ASSERT_TRUE(sync());
    // The pin expires: each member drops it at its next reclaim, which the next write asks for.
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.craft_retain_timeout_s = 1; });
    std::this_thread::sleep_for(std::chrono::seconds(2));
    ASSERT_TRUE(sync());
    craft::client_hdr const committed_mid{9 /* term */, k_mid /* commit_lsn */, k_mid /* all_committed_lsn */};
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_mid, k_mid + 1, probe_page_of(k_mid + 1));
        ASSERT_TRUE(w) << w.error().message();
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= k_j; })) << "the pin expired";
    }
    ASSERT_TRUE(sync());

    constexpr int64_t k_hi = k_mid + 150;
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        (*vol)->craft_dev()->test_hold_catch_up.store(true);
    }
    ASSERT_TRUE(sync());
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        for (int64_t k = k_mid + 2; k <= k_hi; ++k) {
            auto const w = write_slot(*vol, hdr, k, probe_page_of(k));
            ASSERT_TRUE(w) << "slot " << k << ": " << w.error().message();
        }
    }
    ASSERT_TRUE(sync());
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, k_hi));
        ASSERT_TRUE(res) << res.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->durable_state().sync_watermark >= k_hi; }))
            << "member 3 applied the Sync";
    }
    craft::client_hdr const committed_hi{9 /* term */, k_hi /* commit_lsn */, k_hi /* all_committed_lsn */};
    if (me() == 1 || me() == 2) {
        auto vol = hb()->get_volume(id);
        auto const w = write_slot(*vol, committed_hi, k_hi + 1, probe_page_of(k_hi + 1));
        ASSERT_TRUE(w) << w.error().message();
        auto const dev = (*vol)->craft_dev();
        EXPECT_TRUE(wait_until([dev] { return dev->reclaimed_upto() >= k_mid + 2; }))
            << "members 1 and 2 reclaim past what member 3 holds";
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        (*vol)->craft_dev()->test_hold_catch_up.store(false);
    }
    ASSERT_TRUE(sync());
    // Another Sync starts member 3's catch-up, which finds slots no journal holds: it asks for a snapshot. The leader
    // takes one above member 3's index (claim_snapshot_request(), every craft_log_compaction_interval_s), proposing an
    // entry first if nothing committed past it, and nuraft sends it.
    if (after && group(id)->is_leader()) {
        auto vol = hb()->get_volume(id);
        auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, committed_hi, k_hi + 1));
        ASSERT_TRUE(res) << res.error().message();
    }
    ASSERT_TRUE(sync());
    if (me() == 3) {
        auto vol = hb()->get_volume(id);
        auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
        using namespace sisl; // the metric's name literal
        auto const installs = COUNTER_VALUE(impl->metrics(), craft_snapshot_installs);
        auto const caught_up = wait_until([&vol] {
            auto const m = (*vol)->craft_dev()->metrics_sample();
            return !m.snapshot_installing && m.commit_lsn >= k_hi + 1 && m.missing_slots == 0;
        });
        auto const m = (*vol)->craft_dev()->metrics_sample();
        LOGINFO("C2 RESULT: caught_up={} commit={} missing={} catch_up_reclaimed_below={} installs={} -> {}", caught_up,
                m.commit_lsn, m.missing_slots, m.catch_up_reclaimed_below, installs,
                COUNTER_VALUE(impl->metrics(), craft_snapshot_installs));
        EXPECT_TRUE(caught_up) << "member 3 caught up through the snapshot it asked for";
        EXPECT_GT(COUNTER_VALUE(impl->metrics(), craft_snapshot_installs), installs) << "a second snapshot";
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (after) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}

// A move whose new member can't be added (HomeStore's replace_member_add_member_failure flip, once) is rolled back:
// the answer is INTERNAL, the task is gone, `out` votes again and `in` isn't a member, so the group runs on its three
// voters rather than two. The resend, as OM sends it, starts the move afresh and completes it.
TEST_F(CraftVolumeMultiTest, AMoveThatCantAddItsMemberRollsBackAndAResendCompletesIt) {
    if (num_members() != 4) { GTEST_SKIP() << "needs a fourth member, as CraftVolumeMultiReplaceTest runs it"; }
    ASSERT_TRUE(sync());
    auto const id = test_volume_id(51);
    auto const out = member_id(0);
    auto const in = member_id(3);
    if (me() == 0) {
        auto info = vol_info(51);
        info.members.pop_back(); // members 0, 1 and 2
        auto vol = homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
        ASSERT_TRUE(vol) << vol.error().message();
    }
    if (me() <= 2) {
        ASSERT_TRUE(wait_until([&id] { return hb()->get_volume(id).has_value(); }));
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        g_helper->set_flip_point("replace_member_add_member_failure", 1);
        auto const failed = homeblocks::detail::sync_get(hb()->replace_member(id, out, in));
        ASSERT_FALSE(failed);
        EXPECT_EQ(failed.error(), craft::make_error_condition(craft::craft_error::INTERNAL));
        auto const rd = group(id);
        EXPECT_TRUE(wait_until([&rd, &out, &in] {
            auto const members = rd->get_replication_quorum();
            if (members.size() != 3 || std::ranges::find(members, in) != members.end()) return false;
            for (auto const& p : rd->get_replication_status())
                if (p.id_ == out && !p.can_vote) return false;
            return true;
        })) << "rolled back: out votes again, in isn't a member";
        // The rollback proposes the clean without waiting for it to commit, and HomeStore clears the task only as it
        // commits: the check above can pass first.
        EXPECT_TRUE(wait_until([] {
            auto const tasks = homestore::hs()->repl_service().list_replace_member_tasks();
            return tasks && tasks->empty();
        })) << "the task is cleaned";

        // The resend starts it afresh, and completes it.
        EXPECT_TRUE(wait_until([&] {
            return homeblocks::detail::sync_get(hb()->replace_member(id, out, in)).has_value();
        })) << "the move never completed after the rollback";
        auto const members = group(id)->get_replication_quorum();
        EXPECT_EQ(std::ranges::find(members, out), members.end());
        EXPECT_NE(std::ranges::find(members, in), members.end());
    }
    if (me() == 0) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());

    if (me() == 1) {
        auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
        ASSERT_TRUE(deleted) << deleted.error().message();
    }
    if (me() >= 1) {
        EXPECT_TRUE(wait_until([&id] { return !hb()->get_volume(id) && group(id) == nullptr; }));
    }
    ASSERT_TRUE(sync());
}
#endif

int main(int argc, char* argv[]) {
    int parsed_argc = argc;
    char** orig_argv = argv;

    std::vector< std::string > args;
    for (int i = 0; i < argc; ++i) {
        args.emplace_back(argv[i]);
    }

    ::testing::InitGoogleTest(&parsed_argc, argv);
    SISL_OPTIONS_LOAD(parsed_argc, argv, logging, test_common_setup, test_craft_volume_multi_setup, config);
    spdlog::set_pattern("[%D %T%z] [%^%l%$] [%n] [%t] %v");
    // Each member runs on files of its own: a device list would be shared, and wiped, by all of them.
    if (SISL_OPTIONS.count("device_list")) {
        LOGERROR("test_craft_volume_multi gives every member its own files: --device_list is not supported");
        return 1;
    }
    // The members run the tests in one order, meeting at each barrier: a shuffled run needs a seed they all share. An
    // explicit --gtest_random_seed reaches every member with the other arguments.
    if (GTEST_FLAG_GET(shuffle) && GTEST_FLAG_GET(random_seed) == 0) {
        LOGERROR("test_craft_volume_multi runs the tests of every member in one order: --gtest_shuffle needs a "
                 "--gtest_random_seed");
        return 1;
    }
    if (SISL_OPTIONS.count("config_path")) {
        std::filesystem::create_directories(SISL_OPTIONS["config_path"].as< std::string >());
    }

    std::vector< pid_t > members;
    if (me() == 0) {
        auto const shm_name = fmt::format("hb_craft_volume_multi_{}", getpid());
        g_barrier = std::make_unique< MemberBarrier >(shm_name, true /* create */);
        members = start_members(args, shm_name);
    } else {
        g_barrier = std::make_unique< MemberBarrier >(SISL_OPTIONS["shm_name"].as< std::string >(), false);
    }

    g_helper =
        std::make_unique< test_common::HBTestHelper >(fmt::format("test_craft_volume_multi_{}", me()), args, orig_argv);
    auto const id = member_id(me());
    g_helper->set_config_hook([id](home_blocks_config& cfg) {
        cfg.app_mem_size_mb = 4 * 1024; // three of them on one host
        cfg.on_svc_id = [id]() -> async_result< peer_id_t > { co_return id; };
        cfg.repl_mode = replication_mode::CRAFT;
        cfg.repl_svc_port = port_of(me());
        cfg.lookup_peer = [](peer_id_t const& peer) {
            for (uint32_t i = 0; i < num_members(); ++i) {
                if (member_id(i) == peer) { return std::pair< std::string, uint16_t >{"127.0.0.1", port_of(i)}; }
            }
            return std::pair< std::string, uint16_t >{};
        };
    });
    g_helper->setup();
    auto ret = RUN_ALL_TESTS();
    g_barrier->sync(num_members(), wait_timeout_sec()); // nobody shuts down while another member still needs it
    g_helper->teardown();

    for (auto const pid : members) {
        int status = 0;
        waitpid(pid, &status, 0);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            LOGERROR("member with pid {} failed, status {}", pid, status);
            ret = 1;
        }
    }
    return ret;
}
