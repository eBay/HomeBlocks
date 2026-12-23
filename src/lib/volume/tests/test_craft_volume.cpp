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

// CRAFT volume creation (SDSTOR-22894) on a single node: HomeBlocks in CRAFT mode, each volume a one-member RAFT
// group. Covers what doesn't need peers: the create flow end to end, its validation and idempotency, the legacy-op
// guards, the range of CRAFT IO, the journal reattach at restart, the rollback of a failed create, and a replica's
// teardown when its group is destroyed. test_craft_volume_multi covers a group with several members.

#include <algorithm>
#include <csignal>
#include <map>
#include <filesystem>
#include <future>
#include <limits>
#include <set>
#include <thread>
#include <atomic>
#include <spawn.h>
#include <sys/wait.h>
#include <gtest/gtest.h>
#include <sisl/options/options.h>
#include <sisl/flip/flip_client.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <homestore/homestore.hpp>
#include <homestore/blkdata_service.hpp>
#include <homestore/checkpoint/cp_mgr.hpp>
#include <homestore/replication_service.hpp>
#include <libnuraft/buffer.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/snapshot.hxx>
#include <nuraft_mesg/nuraft_mesg.hpp>
#include "hb_internal.hpp"
#include "listener.hpp"
#include "home_blks_config.hpp"
#include "test_common.hpp"
#include <volume/volume.hpp>
#include "craft/craft_repl_dev.hpp" // CraftPeerFetcher, CraftRaftProposer: the login tests' stand-ins
#include "craft/craft_peer_transport.hpp"
#include <craft/peer.hpp>
#include "craft/craft_raft_entries.hpp"
#include "craft/craft_snapshot.hpp"
#include "craft/craft_snapshot_reader.hpp"

SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)
SISL_OPTION_GROUP(test_craft_volume_setup,
                  (repl_port, "", "repl_port", "this node's RAFT port",
                   ::cxxopts::value< uint16_t >()->default_value("47451"), "port"),
                  (crash_repl_port, "", "crash_repl_port", "the RAFT port of the crash case's child processes",
                   ::cxxopts::value< uint16_t >()->default_value("47453"), "port"),
                  (crash_phase, "", "crash_phase", "internal: runs as the crash case's child, before (1) or after (2)",
                   ::cxxopts::value< uint32_t >()->default_value("0"), "phase"),
                  (gc_timer_nsecs, "", "gc_timer_nsecs",
                   "the volume reaper's interval in seconds (HomeBlocksImpl::vol_gc()); reaper_thread_timer_secs if "
                   "unset",
                   ::cxxopts::value< uint32_t >(), "seconds"));

// `config`: --config_path / --override_config, used to shorten HomeStore's repl dev reaper interval.
SISL_OPTIONS_ENABLE(logging, test_common_setup, test_craft_volume_setup, config)

extern char** environ;

std::unique_ptr< test_common::HBTestHelper > g_helper;

using namespace homeblocks;

class CraftVolumeTest : public ::testing::Test {
public:
    // A new volume each call: `base` and a random uuid name it, and its id derives from that name.
    volume_info craft_vol_info(std::string const& base) {
        volume_info info;
        info.name = fmt::format("{}_{}", base, boost::uuids::to_string(boost::uuids::random_generator()()));
        info.id = craft_volume_id(info.name);
        info.size_bytes = 1024 * 1024 * 1024;
        info.page_size = 4096;
        info.repl_mode = replication_mode::CRAFT;
        info.members = {g_helper->svc_id()};
        return info;
    }

    static volume_info clone(volume_info const& info) {
        volume_info c{info.id, info.size_bytes, info.page_size, info.name};
        c.repl_mode = info.repl_mode;
        c.members = info.members;
        return c;
    }

    result< volume_handle > create(volume_info info) {
        return homeblocks::detail::sync_get(hb()->create_volume(std::move(info)));
    }

    shared< home_blocks > hb() { return g_helper->inst(); }

    static shared< homestore::repl_dev > group(volume_id_t const& id) {
        auto rd = homestore::hs()->repl_service().get_repl_dev(id);
        return rd ? rd.value() : nullptr;
    }

    static int64_t groups_without_replica() { return g_helper->groups_without_replica(); }

    // Waits until the RAFT group is gone from HomeStore: its destroy committed and the reaper removed it.
    static bool wait_for_group_gone(volume_id_t const& id, std::chrono::seconds timeout = std::chrono::seconds(60)) {
        auto const deadline = std::chrono::steady_clock::now() + timeout;
        while (group(id) != nullptr && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        return group(id) == nullptr;
    }

    template < typename Pred >
    static bool wait_until(Pred&& pred, std::chrono::seconds timeout = std::chrono::seconds(30)) {
        auto const deadline = std::chrono::steady_clock::now() + timeout;
        while (!pred() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return pred();
    }

    // Removes a volume a test is done with, so that the suite's small index chunks last: its group is destroyed
    // through its leader, this node once its one-member group has elected it (again, after a restart).
    static void remove(volume_id_t const& id) {
        ASSERT_TRUE(wait_until(
            [&id] {
                auto const rd = group(id);
                return rd != nullptr && rd->is_leader();
            },
            std::chrono::seconds(60)));
        ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
        ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    }

    // An InternalLogin's key: a new session with this token and term, at the watermark a login settles, the device's
    // last_append_lsn (a committed Sync's never passes it).
    static std::vector< uint8_t > login_key(volume_handle const& vol, uint64_t client_token, uint64_t term) {
        std::vector< uint8_t > key(sizeof(InternalLoginPayload));
        serialize_internal_login(key.data(), client_token, term, vol->craft_dev()->last_append_lsn());
        return key;
    }

    // An InternalLogin the volume's group committed at raft_lsn, handed to its device as HomeStore does, without a RAFT
    // round.
    static void commit_login(volume_handle const& vol, uint64_t client_token, uint64_t term, int64_t raft_lsn) {
        CraftEntryHeader header{CraftEntryType::InternalLogin};
        auto key = login_key(vol, client_token, term);
        cintrusive< homestore::repl_req_ctx > ctx{};
        vol->craft_dev()->raft_listener().on_commit(
            raft_lsn, sisl::blob{reinterpret_cast< uint8_t* >(&header), sizeof(header)},
            sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    }

    // An InternalLogin through the volume's group, as a login commits it: at a RAFT index the device's entries after a
    // restart follow, unlike commit_login()'s.
    static status propose_login(volume_id_t const& id, uint64_t client_token, uint64_t term) {
        auto const vol = g_helper->inst()->get_volume(id);
        if (!vol) return std::unexpected(std::make_error_condition(std::errc::no_such_device));
        CraftEntryHeader header{CraftEntryType::InternalLogin};
        auto key = login_key(*vol, client_token, term);
        return homeblocks::detail::sync_get(
            make_homestore_raft_proposer(group(id), peer_id_t{})
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&header), sizeof(header)},
                          sisl::blob{key.data(), static_cast< uint32_t >(key.size())}));
    }

    // A SyncRSCommitLSN through group `rd`, proposed in session `term`, voiding the slots `voided`.
    static status propose_sync(shared< homestore::repl_dev > rd, int64_t rs_commit_lsn, uint64_t client_token,
                               uint64_t term, std::vector< int64_t > const& voided) {
        CraftEntryHeader header{CraftEntryType::SyncRSCommitLSN};
        std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(voided.size()));
        serialize_sync_rs_commit_lsn(key.data(), rs_commit_lsn, client_token, term, voided);
        return homeblocks::detail::sync_get(
            make_homestore_raft_proposer(std::move(rd), peer_id_t{})
                ->propose(sisl::blob{reinterpret_cast< uint8_t* >(&header), sizeof(header)},
                          sisl::blob{key.data(), static_cast< uint32_t >(key.size())}));
    }
    // The same through the volume's group.
    static status propose_sync(volume_id_t const& id, int64_t rs_commit_lsn, uint64_t client_token, uint64_t term,
                               std::vector< int64_t > const& voided) {
        return propose_sync(group(id), rs_commit_lsn, client_token, term, voided);
    }

    // A SyncRSCommitLSN the volume's group committed at raft_lsn in session `term`, without Empty verdicts, handed to
    // its device as HomeStore does.
    static void commit_sync(volume_handle const& vol, int64_t rs_commit_lsn, uint64_t client_token, uint64_t term,
                            int64_t raft_lsn) {
        CraftEntryHeader header{CraftEntryType::SyncRSCommitLSN};
        std::vector< uint8_t > key(sync_rs_commit_lsn_key_size(0));
        serialize_sync_rs_commit_lsn(key.data(), rs_commit_lsn, client_token, term, {});
        cintrusive< homestore::repl_req_ctx > ctx{};
        vol->craft_dev()->raft_listener().on_commit(
            raft_lsn, sisl::blob{reinterpret_cast< uint8_t* >(&header), sizeof(header)},
            sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    }

    static constexpr uint64_t k_page = 4096;

    // Writes slot dlsn: one page at page dlsn, every byte 'a' + dlsn.
    static status write_slot(volume_handle const& vol, craft::client_hdr const& hdr, int64_t dlsn) {
        sisl::io_blob_safe data(k_page, 512);
        std::memset(data.bytes(), 'a' + dlsn, k_page);
        auto const w = homeblocks::detail::sync_get(
            homeblocks::async_write(vol, hdr, dlsn, dlsn * k_page, k_page,
                                    sisl::sg_list{.size = k_page, .iovs = {iovec{data.bytes(), k_page}}}));
        if (!w) return std::unexpected(w.error());
        return ok();
    }

    // Whether page dlsn reads back as write_slot() wrote it, at horizon read_lsn.
    static bool reads_back(volume_handle const& vol, craft::client_hdr const& hdr, int64_t read_lsn, int64_t dlsn) {
        sisl::io_blob_safe dest(k_page, 512);
        auto const r = homeblocks::detail::sync_get(
            homeblocks::async_read(vol, hdr, read_lsn, dlsn * k_page, k_page,
                                   sisl::sg_list{.size = k_page, .iovs = {iovec{dest.bytes(), k_page}}}));
        if (!r) {
            LOGERROR("read of slot {} failed: {}", dlsn, r.error().message());
            return false;
        }
        return std::all_of(dest.cbytes(), dest.cbytes() + k_page, [dlsn](uint8_t b) { return b == 'a' + dlsn; });
    }

#ifdef _PRERELEASE
    // At the next restart, HomeStore never reports the replay of this volume's journal, as if its log store were
    // missing.
    static void lose_journal_replay(volume_id_t const& id) {
        flip::FlipClient* fc = iomgr_flip::client_instance();
        flip::FlipCondition this_volume;
        fc->create_condition("", flip::Operator::EQUAL, boost::uuids::to_string(id), &this_volume);
        flip::FlipFrequency freq;
        freq.set_count(1);
        freq.set_percent(100);
        fc->inject_noreturn_flip("craft_journal_replay_lost", std::array< flip::FlipCondition, 1 >{this_volume}, freq);
    }

    // The volumes with a CRAFT state record in the meta service, read as a boot reads them.
    static std::set< volume_id_t > state_records() {
        std::set< volume_id_t > ids;
        for (auto const& [id, sb] :
             std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst())->read_craft_state_records()) {
            ids.insert(id);
        }
        return ids;
    }
#endif
};

TEST_F(CraftVolumeTest, CreateFormsGroupAndAttachesCraftDev) {
    auto info = craft_vol_info("craft_vol_create");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol) << vol.error().message();
    ASSERT_TRUE((*vol)->is_craft());
    ASSERT_NE((*vol)->craft_dev(), nullptr);
    ASSERT_EQ(hb()->get_volume(id).value_or(nullptr), *vol);

    // The volume's RAFT group: this node formed it, leads it, and its persisted config lists the members.
    auto rd = group(id);
    ASSERT_NE(rd, nullptr);
    EXPECT_TRUE(rd->is_leader());
    auto const quorum = rd->get_replication_quorum();
    EXPECT_EQ(quorum.size(), 1u);
    EXPECT_NE(std::find(quorum.begin(), quorum.end(), g_helper->svc_id()), quorum.end());
}

namespace {
// Removes the volume when the test returns, a failed ASSERT included: a test that returns early leaves no volume
// behind for the next one.
template < typename Fixture >
struct RemoveAtExit {
    volume_id_t id;
    ~RemoveAtExit() { Fixture::remove(id); }
};

} // namespace

// The public login fills in the volume's geometry (S7, SDSTOR-22893): the page size, the size, and max_tx from
// craft_max_io_len_mb in bytes. This group has one member, so the poll, through the volume's own peer fetcher, asks
// nobody else.
TEST_F(CraftVolumeTest, LoginReturnsTheVolumesGeometry) {
    auto info = craft_vol_info("craft_vol_login");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol) << vol.error().message();
    RemoveAtExit< CraftVolumeTest > const cleanup{id};

    auto const r = homeblocks::detail::sync_get(homeblocks::login(*vol, 42 /* client_token */));

    ASSERT_TRUE(r) << r.error().message();
    EXPECT_EQ(r->term, 1u);
    EXPECT_EQ(r->dLSN, -1);
    EXPECT_EQ(r->lba_size, 4096u);
    EXPECT_EQ(r->capacity, 1024ull * 1024 * 1024);
    auto const max_io = std::min< uint64_t >(HB_DYNAMIC_CONFIG(craft_max_io_len_mb) * 1024 * 1024,
                                             std::numeric_limits< uint32_t >::max());
    EXPECT_EQ(r->max_tx, static_cast< uint32_t >(max_io / 4096 * 4096)) << "whole pages, within 32 bits";
    ASSERT_EQ(r->members.size(), 1u);
    EXPECT_EQ(r->members[0].id, g_helper->svc_id());
    EXPECT_EQ((*vol)->craft_dev()->term(), 1u);
}

TEST_F(CraftVolumeTest, StatusReportsTheGroupAndTheSession) {
    auto info = craft_vol_info("craft_vol_status");
    auto const id = info.id;
    auto const name = info.name;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol) << vol.error().message();
    RemoveAtExit< CraftVolumeTest > const cleanup{id};

    auto const before = hb()->get_status(id);
    ASSERT_TRUE(before);
    EXPECT_EQ(before->name, name);
    EXPECT_EQ(before->size_bytes, 1024ull * 1024 * 1024);
    EXPECT_EQ(before->page_size, k_page);
    EXPECT_EQ(before->repl_mode, replication_mode::CRAFT);
    ASSERT_TRUE(before->raft);
    EXPECT_EQ(before->raft->stage, "ACTIVE");
    EXPECT_EQ(before->raft->leader, g_helper->svc_id());
    EXPECT_TRUE(before->raft->is_leader);
    EXPECT_TRUE(before->raft->ready_for_traffic);
    EXPECT_GE(before->raft->last_log_idx, before->raft->commit_lsn);
    EXPECT_EQ(before->raft->members, std::vector< peer_id_t >{g_helper->svc_id()});
    ASSERT_EQ(before->raft->peers.size(), 1u);
    EXPECT_EQ(before->raft->peers[0].id, g_helper->svc_id());
    EXPECT_TRUE(before->raft->peers[0].can_vote);
    ASSERT_TRUE(before->craft);
    EXPECT_EQ(before->craft->session.term, 0u);
    EXPECT_FALSE(before->craft->session.recovering);
    EXPECT_FALSE(before->craft->session.faulted);
    EXPECT_EQ(before->craft->data.last_append_lsn, -1);

    auto const login = homeblocks::detail::sync_get(homeblocks::login(*vol, 42 /* client_token */));
    ASSERT_TRUE(login) << login.error().message();
    craft::client_hdr const hdr{.term = login->term, .commit_lsn = -1, .all_committed_lsn = -1};
    ASSERT_TRUE(write_slot(*vol, hdr, 0));
    ASSERT_TRUE(write_slot(*vol, hdr, 1));
    auto const after = hb()->get_status(id);
    ASSERT_TRUE(after);
    ASSERT_TRUE(after->raft);
    ASSERT_TRUE(after->craft);
    EXPECT_GT(after->craft->applied_raft_idx, before->craft->applied_raft_idx) << "the login applied";
    ASSERT_TRUE(wait_until([&] {
        auto const s = hb()->get_status(id);
        return s && s->raft && s->craft && s->raft->commit_lsn >= s->craft->applied_raft_idx;
    }));
    EXPECT_GT(after->data_used_bytes, before->data_used_bytes);
    EXPECT_EQ(after->craft->session.term, 1u);
    EXPECT_EQ(after->craft->session.login_fence_term, 1u);
    EXPECT_EQ(after->craft->session.client_token, 42u);
    EXPECT_EQ(after->craft->data.last_append_lsn, 1);
    EXPECT_EQ(after->craft->data.missing_slots, 0);
}

// get_status() polled throughout a delete: the group's RAFT server is freed by HomeStore's reaper while the volume may
// still be found.
TEST_F(CraftVolumeTest, StatusIsSafeWhileThePartitionIsDeleted) {
    auto info = craft_vol_info("craft_vol_status_delete");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));

    std::atomic< bool > stop{false};
    std::atomic< uint64_t > polls{0};
    std::thread poller([&] {
        while (!stop.load()) {
            (void)hb()->get_status(id);
            polls.fetch_add(1);
        }
    });
    // Each poll counts as a request in flight, so the removal the group's destroy starts may find one and back off; the
    // volume reaper (every second here, --gc_timer_nsecs) then removes it.
    remove(id);
    // Past the reaper's interval (1 s here), which frees the RAFT server.
    std::this_thread::sleep_for(std::chrono::seconds(3));
    stop.store(true);
    poller.join();
    EXPECT_GT(polls.load(), 0u);
    auto const gone = hb()->get_status(id);
    ASSERT_FALSE(gone);
    EXPECT_EQ(gone.error(), volume_error::UNKNOWN_VOLUME);
}

// get_status() polled throughout a session's life: logins, writes, a second client's login and a logout.
TEST_F(CraftVolumeTest, StatusIsSafeThroughLoginsWritesAndLogout) {
    auto info = craft_vol_info("craft_vol_status_io");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol) << vol.error().message();
    RemoveAtExit< CraftVolumeTest > const cleanup{id};

    std::atomic< bool > stop{false};
    std::atomic< uint64_t > polls{0};
    std::atomic< uint64_t > failed{0};
    std::thread poller([&] {
        while (!stop.load()) {
            if (!hb()->get_status(id)) failed.fetch_add(1);
            polls.fetch_add(1);
        }
    });
    struct JoinAtExit {
        std::atomic< bool >& stop;
        std::thread& t;
        ~JoinAtExit() {
            stop.store(true);
            if (t.joinable()) t.join();
        }
    } join_poller{stop, poller};

    auto const first = homeblocks::detail::sync_get(homeblocks::login(*vol, 42 /* client_token */));
    ASSERT_TRUE(first) << first.error().message();
    craft::client_hdr const hdr1{.term = first->term, .commit_lsn = -1, .all_committed_lsn = -1};
    for (int64_t dlsn = 0; dlsn < 8; ++dlsn) {
        ASSERT_TRUE(write_slot(*vol, hdr1, dlsn));
    }
    ASSERT_TRUE(homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr1)));
    auto const second = homeblocks::detail::sync_get(homeblocks::login(*vol, 43 /* client_token */));
    ASSERT_TRUE(second) << second.error().message();
    craft::client_hdr const hdr2{.term = second->term, .commit_lsn = -1, .all_committed_lsn = -1};
    ASSERT_TRUE(write_slot(*vol, hdr2, second->dLSN + 1));
    ASSERT_TRUE(homeblocks::detail::sync_get(homeblocks::logout(*vol, hdr2)));

    stop.store(true);
    poller.join();
    EXPECT_GT(polls.load(), 0u);
    EXPECT_EQ(failed.load(), 0u);
    auto const after = hb()->get_status(id);
    ASSERT_TRUE(after && after->craft);
    EXPECT_EQ(after->craft->session.term, second->term);
}

// client_token 0 is the leader's stand-in's: the public login refuses it, and installs no session.
TEST_F(CraftVolumeTest, LoginRefusesTheStandInsToken) {
    auto info = craft_vol_info("craft_vol_login_token_0");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol) << vol.error().message();
    RemoveAtExit< CraftVolumeTest > const cleanup{id};

    auto const r = homeblocks::detail::sync_get(homeblocks::login(*vol, 0 /* client_token */));

    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), std::make_error_condition(std::errc::invalid_argument));
    EXPECT_EQ((*vol)->craft_dev()->term(), 0u);
}

TEST_F(CraftVolumeTest, CreateRetryReturnsTheVolume) {
    auto const info = craft_vol_info("craft_vol_retry");
    auto const id = info.id;
    auto first = create(clone(info));
    ASSERT_TRUE(first);
    auto second = create(clone(info));
    ASSERT_TRUE(second);
    EXPECT_EQ(*first, *second);

    // Same id, different parameters: not a retry.
    auto other = clone(info);
    other.size_bytes *= 2;
    auto clash = create(std::move(other));
    ASSERT_FALSE(clash);
    EXPECT_EQ(clash.error(), std::errc::invalid_argument);
    EXPECT_EQ(hb()->get_volume(id).value_or(nullptr), *first);

    // Same parameters, another replica set: not a retry either. The group keeps its members.
    auto more = clone(info);
    more.members.push_back(boost::uuids::random_generator()());
    auto moved = create(std::move(more));
    ASSERT_FALSE(moved);
    EXPECT_EQ(moved.error(), std::errc::invalid_argument);
    EXPECT_EQ(group(id)->get_replication_quorum(), std::vector< homestore::replica_id_t >{g_helper->svc_id()});
    EXPECT_EQ(hb()->get_volume(id).value_or(nullptr), *first);
}

// replace_member refuses what can't be a move, and changes nothing then: the member leaving asked to drive its own
// replacement, a member that isn't one, the same member in and out, an unknown partition. (The move itself needs more
// than one member: test_craft_volume_multi.)
TEST_F(CraftVolumeTest, ReplaceMemberRefusesWhatCantBeAMove) {
    auto info = craft_vol_info("craft_vol_replace");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto const me = g_helper->svc_id();
    auto const other = boost::uuids::random_generator()();
    auto const replace = [this](volume_id_t const& v, peer_id_t const& out, peer_id_t const& in) {
        return homeblocks::detail::sync_get(hb()->replace_member(v, out, in));
    };

    auto st = replace(id, me, other);
    ASSERT_FALSE(st);
    EXPECT_EQ(st.error(), std::errc::invalid_argument) << "asked of the member leaving";
    st = replace(id, other, boost::uuids::random_generator()());
    ASSERT_FALSE(st);
    EXPECT_EQ(st.error(), std::errc::invalid_argument) << "out isn't a member";
    st = replace(id, other, other);
    ASSERT_FALSE(st);
    EXPECT_EQ(st.error(), std::errc::invalid_argument) << "the same member in and out";
    st = replace(boost::uuids::random_generator()(), other, boost::uuids::random_generator()());
    ASSERT_FALSE(st);
    EXPECT_EQ(st.error(), volume_error::UNKNOWN_VOLUME);
    EXPECT_EQ(group(id)->get_replication_quorum(), std::vector< homestore::replica_id_t >{me});
}

TEST_F(CraftVolumeTest, CreateRejectsInvalidRequests) {
    auto expect_rejected = [this](volume_info info) {
        auto const id = info.id;
        auto vol = create(std::move(info));
        ASSERT_FALSE(vol);
        EXPECT_EQ(vol.error(), std::errc::invalid_argument);
        EXPECT_FALSE(hb()->get_volume(id));
        EXPECT_EQ(group(id), nullptr); // nothing formed
    };

    auto no_members = craft_vol_info("no_members");
    no_members.members.clear();
    expect_rejected(std::move(no_members));

    auto not_a_member = craft_vol_info("not_a_member");
    not_a_member.members = {boost::uuids::random_generator()()};
    expect_rejected(std::move(not_a_member));

    auto duplicated = craft_vol_info("duplicated");
    duplicated.members.push_back(g_helper->svc_id());
    expect_rejected(std::move(duplicated));

    auto not_craft = craft_vol_info("not_craft");
    not_craft.repl_mode = replication_mode::DISABLED;
    expect_rejected(std::move(not_craft));

    // A CRAFT page is a HomeStore data block.
    for (uint64_t const page_size : {0ul, 512ul, 8192ul}) {
        auto wrong_page = craft_vol_info("wrong_page");
        wrong_page.page_size = page_size;
        expect_rejected(std::move(wrong_page));
    }

    // Whole pages only, and at least one: a partial last page could never be written.
    for (uint64_t const size : {0ul, 4096ul + 1, (1ul << 30) - 2048}) {
        auto wrong_size = craft_vol_info("wrong_size");
        wrong_size.size_bytes = size;
        expect_rejected(std::move(wrong_size));
    }

    // Longer than the superblock keeps, or with a NUL: it would come back cut short after a restart.
    expect_rejected(craft_vol_info(std::string(volume::MAX_NAME_LEN + 1, 'n')));
    expect_rejected(craft_vol_info(std::string("nul\0name", 8)));

    // An id that isn't its name's: a create of that name on another member would form another group. Also an existing
    // volume's id under another name.
    auto foreign_id = craft_vol_info("foreign_id");
    foreign_id.id = boost::uuids::random_generator()();
    expect_rejected(std::move(foreign_id));
    auto const existing = craft_vol_info("craft_vol_renamed");
    ASSERT_TRUE(create(clone(existing)));
    auto renamed = clone(existing);
    renamed.name += "_other";
    auto const vol = create(std::move(renamed));
    ASSERT_FALSE(vol);
    EXPECT_EQ(vol.error(), std::errc::invalid_argument);
    EXPECT_TRUE(hb()->get_volume(existing.id)); // untouched
}

#ifdef _PRERELEASE
// A CreateVolume entry is log data: as it arrives and as it commits, it is held to the rules its proposer applied. One
// no proposer here would let through (a zero page size) is refused rather than sized: no replica, no division by zero.
// Its group is here, as a real entry's is: a create of the volume failed its apply here and left it without a replica.
TEST_F(CraftVolumeTest, AMalformedCreateVolumeEntryIsRefused) {
    auto info = craft_vol_info("craft_vol_zero_page");
    auto const id = info.id;
    g_helper->set_flip_point("craft_create_volume_apply_error", 1);
    g_helper->set_flip_point("craft_create_volume_no_rollback", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_apply_error");
    g_helper->remove_flip("craft_create_volume_no_rollback");
    ASSERT_NE(group(id), nullptr);

    info.page_size = 0;
    std::vector< uint8_t > key(create_volume_key_size(info.members.size(), info.name.size()));
    serialize_create_volume(key.data(), info);
    sisl::blob const entry{key.data(), static_cast< uint32_t >(key.size())};
    auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst());
    impl->warn_if_create_wont_fit(1 /* lsn */, entry);
    impl->on_create_volume_commit(1 /* lsn */, entry, {} /* ctx */, false /* replaying */);
    EXPECT_FALSE(hb()->get_volume(id));

    ASSERT_TRUE(wait_until([&id] {
        auto const rd = group(id);
        return rd != nullptr && rd->is_leader();
    }));
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
    ASSERT_TRUE(wait_for_group_gone(id));
}
#endif

// One local replica per volume: a snapshot that arrives once a CreateVolume made the replica creates none, rather than
// a second whose records would outlive its dropped vol_map_ entry. (The same gate holds while either is still making
// it.)
TEST_F(CraftVolumeTest, ASnapshotCreatesNoReplicaOverOneACreateVolumeMade) {
    auto info = craft_vol_info("craft_vol_snap_over_create");
    auto const id = info.id;
    auto const vol = create(clone(info));
    ASSERT_TRUE(vol);
    auto const impl = std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst());
    auto const st = impl->create_craft_volume_from_snapshot_for_test(clone(info));
    ASSERT_FALSE(st);
    EXPECT_EQ(st.error(), std::errc::operation_in_progress);
    auto const again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    EXPECT_EQ(again->get(), vol->get()) << "the replica the CreateVolume made";
    EXPECT_FALSE((*again)->craft_dev()->snapshot_installing()) << "not held for an install";
    remove(id);
}

TEST_F(CraftVolumeTest, LegacyOpsRejected) {
    auto vol = create(craft_vol_info("craft_vol_legacy_ops"));
    ASSERT_TRUE(vol);

    std::vector< uint8_t > buf(4096);
    sisl::sg_list sgs{.size = buf.size(), .iovs = {iovec{buf.data(), buf.size()}}};
    auto w = homeblocks::detail::sync_get(async_write(*vol, 0, sgs));
    auto r = homeblocks::detail::sync_get(async_read(*vol, 0, sgs));
    ASSERT_FALSE(w);
    EXPECT_EQ(w.error(), std::errc::operation_not_supported);
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), std::errc::operation_not_supported);

    // remove_volume isn't one of them: it deletes the partition.
    auto const id = (*vol)->id();
    ASSERT_TRUE(homeblocks::detail::sync_get(hb()->remove_volume(id)));
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
}

// A CRAFT write or read must lie within the volume, also where addr + len wraps around.
TEST_F(CraftVolumeTest, IOBeyondTheVolumeRejected) {
    auto info = craft_vol_info("craft_vol_beyond");
    uint64_t const size = info.size_bytes;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    craft::client_hdr const hdr{0 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    uint64_t const page = 4096;
    std::vector< uint8_t > buf(2 * page);
    auto read = [&](uint64_t addr, uint64_t len) {
        return homeblocks::detail::sync_get(homeblocks::async_read(
            *vol, hdr, 0 /* read_lsn */, addr, len, sisl::sg_list{.size = len, .iovs = {iovec{buf.data(), len}}}));
    };

    // The last page is in: never written, so a hole.
    auto const last = read(size - page, page);
    ASSERT_TRUE(last) << last.error().message();

    // Past the end, across it, and wrapping around 2^64.
    for (auto const& [addr, len] : std::vector< std::pair< uint64_t, uint64_t > >{
             {size, page}, {size - page, 2 * page}, {std::numeric_limits< uint64_t >::max() - page + 1, 2 * page}}) {
        auto const w = homeblocks::detail::sync_get(
            homeblocks::async_write(*vol, hdr, 1 /* dlsn */, addr, len, sisl::sg_list{} /* zeros */));
        ASSERT_FALSE(w) << addr << "+" << len;
        EXPECT_EQ(w.error(), std::errc::invalid_argument) << addr << "+" << len;
        auto const r = read(addr, len);
        ASSERT_FALSE(r) << addr << "+" << len;
        EXPECT_EQ(r.error(), std::errc::invalid_argument) << addr << "+" << len;
    }
}

TEST_F(CraftVolumeTest, RestartReattachesJournal) {
    auto const info = craft_vol_info("craft_vol_restart");
    auto const id = info.id;
    ASSERT_TRUE(create(clone(info)));

    // Twice: a journal HomeStore purged as unopened at the first restart would be gone at the second.
    for (int i = 0; i < 2; ++i) {
        g_helper->restart();
        auto vol = hb()->get_volume(id);
        ASSERT_TRUE(vol);
        EXPECT_TRUE((*vol)->is_craft());
        EXPECT_NE((*vol)->craft_dev(), nullptr) << "journal not reattached after restart " << i;
        EXPECT_NE(group(id), nullptr);
    }

    // A retry of the original create still matches the recovered volume, its name read back from the superblock.
    auto retry = create(clone(info));
    ASSERT_TRUE(retry) << retry.error().message();
    EXPECT_EQ(*retry, hb()->get_volume(id).value_or(nullptr));

    // Creating after a restart: a new journal logdev, now that the log store service has started.
    auto after = create(craft_vol_info("craft_vol_after_restart"));
    ASSERT_TRUE(after);
    EXPECT_NE((*after)->craft_dev(), nullptr);
}

#ifdef _PRERELEASE
// A reattach that takes a while (held here by a flip): init returns only once the device is recovered and published.
TEST_F(CraftVolumeTest, InitWaitsForTheReattach) {
    auto info = craft_vol_info("craft_vol_slow_reattach");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    g_helper->set_retval_flip("craft_reattach_delay_ms", 2000 /* ms */, 1000 /* every volume */);
    auto const start = std::chrono::steady_clock::now();
    g_helper->restart();
    g_helper->remove_flip("craft_reattach_delay_ms");
    EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::seconds(2)) << "the reattach wasn't held";
    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    EXPECT_NE((*vol)->craft_dev(), nullptr);
    remove(id);
}
#endif

// While the device is being reattached, a RetainFrom's pin (taken at its pre-commit) and the commits held with it reach
// the device in the order they came. A ReleaseRetain committed before a new pin of the same snapshot leaves that pin;
// one committed after the pin releases it.
TEST_F(CraftVolumeTest, HeldPinsAndCommitsReachTheDeviceInOrder) {
    auto info = craft_vol_info("craft_vol_held_pins");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    CraftEntryHeader const h{CraftEntryType::ReleaseRetain};
    auto const* hp = reinterpret_cast< uint8_t const* >(&h);
    std::vector< uint8_t > const header(hp, hp + sizeof(h));
    auto const key = serialize_release_retain(100, 7);
    int64_t lsn = 1'000'000; // past anything the group committed: applied, not skipped as a replay
    auto const release = [&] {
        cintrusive< homestore::repl_req_ctx > ctx{};
        return (*vol)->deliver_craft_entry(++lsn, /*raft_term=*/0,
                                           sisl::blob{header.data(), static_cast< uint32_t >(header.size())},
                                           sisl::blob{key.data(), static_cast< uint32_t >(key.size())}, {}, ctx);
    };

    // The release first, then a newer round's pin (its RetainFrom after the release in the log): the pin stays.
    auto dev = (*vol)->unpublish_craft_dev_for_test();
    ASSERT_NE(dev, nullptr);
    ASSERT_TRUE(release());
    (*vol)->pin_craft_retain(100, 7, -1, lsn + 10);
    EXPECT_TRUE(dev->retain_pins().empty()) << "held, not applied, until published";
    (*vol)->publish_craft_dev_for_test(dev);
    ASSERT_EQ(dev->retain_pins().size(), 1u) << "an earlier release took a pin that came after it";
    EXPECT_EQ(dev->retain_pins().front(), (CraftRetainPin{.raft_idx = 100, .digest = 7, .w = -1, .entry = lsn + 10}));

    // The pin first, then the release: it goes.
    dev->unpin_retain(100, 7);
    dev = (*vol)->unpublish_craft_dev_for_test();
    ASSERT_NE(dev, nullptr);
    (*vol)->pin_craft_retain(100, 7, -1, ++lsn);
    ASSERT_TRUE(release()); // after it in the log
    (*vol)->publish_craft_dev_for_test(dev);
    EXPECT_TRUE(dev->retain_pins().empty()) << "a released pin came back";

    // A pin rolled back while held goes too.
    dev = (*vol)->unpublish_craft_dev_for_test();
    (*vol)->pin_craft_retain(101, 8, -1, lsn + 20);
    (*vol)->unpin_craft_retain(101, 8, lsn + 20);
    (*vol)->publish_craft_dev_for_test(dev);
    EXPECT_TRUE(dev->retain_pins().empty()) << "a rolled back pin was held";
    remove(id);
}

namespace {
// A snapshot context as HomeStore's nuraft_snapshot_context serializes one: the nuraft snapshot's own encoding.
class NuraftSnapshotContext : public homestore::snapshot_context {
public:
    explicit NuraftSnapshotContext(nuraft::snapshot& snp) :
            snapshot_context(static_cast< int64_t >(snp.get_last_log_idx())), buf_{snp.serialize()} {}
    explicit NuraftSnapshotContext(std::vector< uint8_t > bytes) : snapshot_context(0), bytes_{std::move(bytes)} {}
    sisl::io_blob_safe serialize() override {
        auto const* data = buf_ ? buf_->data_begin() : bytes_.data();
        auto const size = buf_ ? buf_->size() : bytes_.size();
        sisl::io_blob_safe blob{static_cast< uint32_t >(size)};
        std::memcpy(blob.bytes(), data, size);
        return blob;
    }

private:
    nuraft::ptr< nuraft::buffer > buf_;
    std::vector< uint8_t > bytes_;
};
} // namespace

// An installed snapshot raises the fence to its last entry's RAFT term, read from the context HomeStore hands over.
TEST_F(CraftVolumeTest, ASnapshotsRaftTermIsReadFromItsContext) {
    nuraft::snapshot snp{/*last_log_idx=*/120, /*last_log_term=*/7, nuraft::cs_new< nuraft::cluster_config >()};
    NuraftSnapshotContext ctx{snp};
    EXPECT_EQ(snapshot_raft_term(ctx), 7u);

    NuraftSnapshotContext garbage{std::vector< uint8_t >{1, 2, 3}};
    EXPECT_EQ(snapshot_raft_term(garbage), 0u) << "a context that doesn't parse raises nothing";
}

// A RAFT term recorded on the volume (any committed entry's, or an installed snapshot's) raises the device's peer-plane
// fence, also while the device isn't published yet: it is handed over first, when it is.
TEST_F(CraftVolumeTest, ARaftTermNotedBeforeTheDeviceIsPublishedReachesIt) {
    auto info = craft_vol_info("craft_vol_raft_term_held");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const before = (*vol)->craft_dev()->raft_term();

    (*vol)->note_craft_raft_term(before + 2);
    EXPECT_EQ((*vol)->craft_dev()->raft_term(), before + 2);

    auto dev = (*vol)->unpublish_craft_dev_for_test();
    ASSERT_NE(dev, nullptr);
    (*vol)->note_craft_raft_term(before + 5);
    EXPECT_EQ(dev->raft_term(), before + 2) << "held until published";
    (*vol)->publish_craft_dev_for_test(dev);
    EXPECT_EQ(dev->raft_term(), before + 5);
    remove(id);
}

// A partition's session is in its durable state record, persisted before the login takes effect: a restart restores it,
// and so does the next one.
TEST_F(CraftVolumeTest, SessionSurvivesRestarts) {
    auto info = craft_vol_info("craft_vol_session");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
#ifdef _PRERELEASE
    EXPECT_TRUE(state_records().contains(id));
#endif

    for (int i = 0; i < 2; ++i) {
        g_helper->restart();
        auto again = hb()->get_volume(id);
        ASSERT_TRUE(again);
        ASSERT_NE((*again)->craft_dev(), nullptr) << "restart " << i;
        EXPECT_EQ((*again)->craft_dev()->term(), 7u) << "restart " << i;
        EXPECT_EQ((*again)->craft_dev()->client_token(), 42u) << "restart " << i;
    }
    remove(id);
}

// Writes a member acknowledged but nothing committed to the index yet live only in its journal: a restart rebuilds them
// from it, and they read back.
TEST_F(CraftVolumeTest, UnappliedJournalWritesSurviveARestart) {
    auto info = craft_vol_info("craft_vol_journal_writes");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }

    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_NE((*again)->craft_dev(), nullptr);
    EXPECT_EQ((*again)->craft_dev()->last_append_lsn(), 2);
    EXPECT_EQ((*again)->craft_dev()->commit_lsn(), -1);
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn) {
        EXPECT_TRUE(reads_back(*again, hdr, 2 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }
    remove(id);
}

namespace {
// The peer plane to one other device in this process: its callee entry points, called directly. It serves each data
// slot's bytes at an odd address, as a reply off the wire does: there they sit wherever they landed in it.
class PeerDevice : public CraftPeerFetcher {
public:
    explicit PeerDevice(CraftReplDev* dev) : dev_{dev} {}
    async_result< RsCommitLsnReply > get_rs_commit_lsn(uint64_t, bool) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    async_result< std::vector< JournalSlot > > fetch_data(const std::vector< int64_t >& lsns, uint32_t) override {
        auto r = co_await dev_->fetch_data(lsns);
        if (r) unalign(*r);
        co_return r;
    }
    async_result< FetchRangeResult > fetch_range(std::vector< LsnRange > ranges, uint64_t max_bytes,
                                                 uint32_t) override {
        auto r = co_await dev_->fetch_range(std::move(ranges), max_bytes);
        if (r) unalign(r->slots);
        ++range_calls;
        co_return r;
    }
    std::atomic< int > range_calls{0}; // fetch_range() replies given
    std::atomic< int > unaligned{0};   // data slots served at an odd address
    async_result< std::vector< QuorumSlotResponse > > fetch_from_quorum(std::vector< int64_t >, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }
    async_result< std::vector< QuorumLsnResponse > > poll_quorum_lsns(uint64_t, bool, uint32_t) override {
        co_return std::unexpected(std::make_error_condition(std::errc::not_supported));
    }

private:
    // Moves each data slot's bytes one past the start of a buffer of their own (allocated at least 2-aligned).
    void unalign(std::vector< JournalSlot >& slots) {
        for (auto& s : slots) {
            if (s.data.iovs.size() != 1 || s.data.size == 0) continue;
            auto moved = std::make_shared< std::vector< uint8_t > >(s.data.size + 1);
            std::memcpy(moved->data() + 1, s.data.iovs[0].iov_base, s.data.size);
            s.data.iovs[0] = iovec{moved->data() + 1, s.data.size};
            s.owned_data = std::move(moved);
            ++unaligned;
        }
    }

    CraftReplDev* dev_;
};
} // namespace

// Payload transfer (resync.md §4.3): over HomeStore on both sides, a responder serves a data slot's bytes through its
// own journal record's blocks, and the lagging member's catch-up journals them under the slot's checksums. The bytes
// come at an odd address, which a device doing direct I/O refuses to write from: the journal copies them into an
// aligned buffer first. The slots commit, and read back with the holder's bytes.
TEST_F(CraftVolumeTest, CatchUpInstallsTheBytesAPeerServes) {
    auto holder_info = craft_vol_info("craft_vol_catch_up_holder");
    auto const holder_id = holder_info.id;
    auto holder = create(std::move(holder_info));
    ASSERT_TRUE(holder) << holder.error().message();
    RemoveAtExit< CraftVolumeTest > const remove_holder{holder_id};
    // The lagging member's peer plane. Declared before that member's removal, so that it goes after it: the removal
    // stops the device, and the stop waits out every round still fetching or polling through it.
    PeerDevice peer{(*holder)->craft_dev()};
    auto lagging_info = craft_vol_info("craft_vol_catch_up_lagging");
    auto const lagging_id = lagging_info.id;
    auto lagging = create(std::move(lagging_info));
    ASSERT_TRUE(lagging) << lagging.error().message();
    RemoveAtExit< CraftVolumeTest > const remove_lagging{lagging_id};

    commit_login(*holder, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    commit_login(*lagging, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&holder] { return (*holder)->craft_dev()->term() == 7; }));
    ASSERT_TRUE(wait_until([&lagging] { return (*lagging)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn) {
        auto const w = write_slot(*holder, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }

    (*lagging)->craft_dev()->set_peer_fetcher(&peer);
    commit_sync(*lagging, 2 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&lagging] { return (*lagging)->craft_dev()->commit_lsn() == 2; }))
        << "commit_lsn=" << (*lagging)->craft_dev()->commit_lsn();
    EXPECT_EQ((*lagging)->craft_dev()->missing_count(), 0u);
    EXPECT_GE(peer.unaligned.load(), 3) << "each slot's bytes came from the peer";
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn)
        EXPECT_TRUE(reads_back(*lagging, hdr, 2 /* read_lsn */, dlsn)) << "slot " << dlsn;
}

// Slots a SyncRSCommitLSN committed to the index read back after a restart, as do those it left in the journal.
TEST_F(CraftVolumeTest, CommittedSlotsSurviveARestart) {
    auto info = craft_vol_info("craft_vol_committed_slots");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    commit_sync(*vol, 2 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() == 2; }));

    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_NE((*again)->craft_dev(), nullptr);
    EXPECT_EQ((*again)->craft_dev()->last_append_lsn(), 3);
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        EXPECT_TRUE(reads_back(*again, hdr, 3 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }
    remove(id);
}

// A shutdown stops the CRAFT devices together. Each takes its frontier to its commit_lsn with a forced checkpoint, and
// HomeStore folds the triggers that find a flush running into one checkpoint after it: a few, not one per partition.
TEST_F(CraftVolumeTest, AShutdownCheckpointsThePartitionsTogether) {
    constexpr int64_t k_partitions = 4;
    std::vector< volume_id_t > ids;
    for (int64_t i = 0; i < k_partitions; ++i) {
        auto info = craft_vol_info("craft_vol_shutdown_checkpoint");
        info.size_bytes = 128 * 1024 * 1024; // a data chunk each
        ids.push_back(info.id);
        auto vol = create(std::move(info));
        ASSERT_TRUE(vol);
        commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
        craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
        auto const w = write_slot(*vol, hdr, 0 /* dlsn */);
        ASSERT_TRUE(w) << w.error().message();
        // Below the checkpoint interval: the frontier stays behind until the shutdown takes it there.
        commit_sync(*vol, 0 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
        ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() == 0; }));
    }

    auto const before = homestore::cp_mgr().cp_guard()->id();
    std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst())->stop_craft_devices();
    auto const checkpoints = homestore::cp_mgr().cp_guard()->id() - before;
    EXPECT_GE(checkpoints, 1);
    EXPECT_LT(checkpoints, k_partitions) << "a checkpoint per partition";

    g_helper->restart();
    for (auto const& id : ids) {
        remove(id);
    }
}

// The donor's side of a snapshot (resync.md 4.9) on a real partition: the tuple captured at L is the committed state,
// and a whole transfer through the device's own index and blocks carries exactly the slots up to W, each with its data.
// The record a snapshot leaves survives a restart.
TEST_F(CraftVolumeTest, SnapshotCarriesTheCommittedVolume) {
    auto info = craft_vol_info("craft_vol_snapshot");
    auto const id = info.id;
    auto const size_bytes = info.size_bytes;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 6; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    commit_sync(*vol, 3 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() == 3; }));

    auto const dev = (*vol)->craft_dev_ref();
    auto const tuple = dev->capture_snapshot_tuple();
    EXPECT_EQ(tuple.session_term, 7u);
    EXPECT_EQ(tuple.client_token, 42u);
    EXPECT_EQ(tuple.data_watermark, 3);
    EXPECT_GE(tuple.sync_watermark, 3);
    EXPECT_TRUE(tuple.empty_lsns.empty());
    ASSERT_EQ(tuple.logins.size(), 1u) << "the login, which a receiver needs to tell the slots it dropped";
    EXPECT_EQ(tuple.logins[0].first, 7u);

    using namespace homeblocks::craft_snapshot;
    snapshot_meta meta{.raft_idx = 1001, .digest = tuple_digest(tuple), .tuple = tuple, .lba_size = k_page};
    meta.total_lbas = size_bytes / k_page;
    meta.region_lbas = meta.total_lbas / 4;
    meta.region_count = region_count(meta.total_lbas, meta.region_lbas);
    auto source = CraftReplDev::make_snapshot_source(dev, meta.total_lbas);
    snapshot_reader rd{meta, *source, 2 * k_page /* two LBAs a batch */, 0x8005};

    std::map< lba_t, std::vector< uint8_t > > carried;
    uint64_t next = *obj_id{}.pack();
    size_t objects = 0;
    bool trailer = false;
    while (objects < 100) {
        auto const r = rd.serve(next);
        if (r.st == snapshot_reader::status::last) break;
        ASSERT_EQ(r.st, snapshot_reader::status::ok) << "object " << std::hex << next;
        auto const obj = decode(r.blob.data(), r.blob.size());
        ASSERT_TRUE(obj);
        ++objects;
        if (std::holds_alternative< snapshot_meta >(*obj)) {
            EXPECT_EQ(std::get< snapshot_meta >(*obj), meta);
            next = *obj_id{.region = 1, .batch = 1}.pack();
        } else if (std::holds_alternative< region_batch >(*obj)) {
            auto const& b = std::get< region_batch >(*obj);
            EXPECT_LE(b.lbas.size(), 2u);
            for (size_t i = 0; i < b.lbas.size(); ++i)
                carried[b.lbas[i].lba] =
                    std::vector< uint8_t >(b.data.begin() + i * k_page, b.data.begin() + (i + 1) * k_page);
            next = !b.last_in_region           ? *obj_id{.region = b.region, .batch = b.batch + 1}.pack()
                : b.region < meta.region_count ? *obj_id{.region = b.region + 1, .batch = 1}.pack()
                                               : *obj_id{.region = meta.region_count + 1}.pack();
        } else {
            EXPECT_EQ(std::get< snapshot_trailer >(*obj).w_hi, 5) << "the member's last_append_lsn";
            trailer = true;
            next = LAST_OBJ_ID;
        }
    }
    EXPECT_TRUE(trailer);
    ASSERT_EQ(carried.size(), 4u) << "the slots up to W are indexed; 4 and 5 aren't committed yet";
    for (lba_t lba = 0; lba < 4; ++lba) {
        EXPECT_TRUE(std::all_of(carried[lba].begin(), carried[lba].end(),
                                [lba](uint8_t b) { return b == 'a' + static_cast< int >(lba); }))
            << "lba " << lba;
    }

    // A real snapshot of the group: HomeStore calls create_snapshot(), which keeps its record, and it survives a
    // restart (nuraft reads it back through last_snapshot() while the group recovers).
    source.reset();
    auto const raft = group(id);
    ASSERT_TRUE(raft);
    raft->trigger_snapshot_creation(raft->get_last_commit_lsn(), true /* wait_for_commit */);
    auto impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
    auto const before = impl->craft_snapshot(id);
    ASSERT_TRUE(before) << "create_snapshot keeps a record";
    auto const decoded = decode(before->meta.data(), before->meta.size());
    ASSERT_TRUE(decoded && std::holds_alternative< snapshot_meta >(*decoded));
    auto const& kept = std::get< snapshot_meta >(*decoded);
    EXPECT_EQ(kept.raft_idx, before->lsn);
    EXPECT_EQ(kept.tuple, tuple) << "the tuple captured at L";
    EXPECT_EQ(kept.total_lbas, size_bytes / k_page);
    EXPECT_GT(before->ctx.size(), 0u);
    g_helper->restart();
    impl = std::dynamic_pointer_cast< HomeBlocksImpl >(hb());
    auto const after = impl->craft_snapshot(id);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->lsn, before->lsn);
    EXPECT_EQ(after->meta, before->meta);
    ASSERT_EQ(after->ctx.size(), before->ctx.size());
    EXPECT_EQ(std::memcmp(after->ctx.cbytes(), before->ctx.cbytes(), before->ctx.size()), 0);
    remove(id);
    EXPECT_FALSE(impl->craft_snapshot(id)) << "removed with its group";
}

// The receiver's side of a snapshot (resync.md 4.9) on real partitions: a donor volume's snapshot, served by its
// reader, installed into a fresh volume through the install barrier. The receiver ends with the donor's committed
// data and session; IO is refused while the barrier is up, and a restart in the middle of an install comes back behind
// it.
TEST_F(CraftVolumeTest, ASnapshotInstallsIntoAnotherPartition) {
    using namespace homeblocks::craft_snapshot;
    auto donor_info = craft_vol_info("craft_vol_snap_donor");
    auto const donor_id = donor_info.id;
    auto const size_bytes = donor_info.size_bytes;
    auto donor = create(std::move(donor_info));
    ASSERT_TRUE(donor);
    commit_login(*donor, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&donor] { return (*donor)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 6; ++dlsn) {
        auto const w = write_slot(*donor, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    commit_sync(*donor, 3 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&donor] { return (*donor)->craft_dev()->commit_lsn() == 3; }));

    auto const donor_dev = (*donor)->craft_dev_ref();
    snapshot_meta meta{.raft_idx = 1001, .tuple = donor_dev->capture_snapshot_tuple(), .lba_size = k_page};
    meta.digest = tuple_digest(meta.tuple);
    meta.total_lbas = size_bytes / k_page;
    meta.region_lbas = meta.total_lbas / 2;
    meta.region_count = region_count(meta.total_lbas, meta.region_lbas);

    auto recv_info = craft_vol_info("craft_vol_snap_receiver");
    auto const recv_id = recv_info.id;
    auto receiver = create(std::move(recv_info));
    ASSERT_TRUE(receiver);
    auto const dev = (*receiver)->craft_dev_ref();

    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), meta.raft_idx);
    ASSERT_TRUE(p) << p.error().message();
    EXPECT_TRUE(dev->snapshot_installing());
    EXPECT_FALSE(write_slot(*receiver, craft::client_hdr{0, -1, -1}, 0)) << "the barrier admits no write";

    auto source = CraftReplDev::make_snapshot_source(donor_dev, meta.total_lbas);
    snapshot_reader rd{meta, *source, 2 * k_page, 0x8005};
    int64_t w_hi = -1;
    uint64_t next = *obj_id{.region = 1, .batch = 1}.pack();
    for (int i = 0; i < 100 && next != LAST_OBJ_ID; ++i) {
        auto const r = rd.serve(next);
        ASSERT_EQ(r.st, snapshot_reader::status::ok);
        auto const obj = decode(r.blob.data(), r.blob.size());
        ASSERT_TRUE(obj);
        if (std::holds_alternative< region_batch >(*obj)) {
            auto const& b = std::get< region_batch >(*obj);
            auto const st = dev->install_snapshot_batch(b);
            ASSERT_TRUE(st) << st.error().message();
            if (b.last_in_region) dev->release_snapshot_frees();
            next = !b.last_in_region           ? *obj_id{.region = b.region, .batch = b.batch + 1}.pack()
                : b.region < meta.region_count ? *obj_id{.region = b.region + 1, .batch = 1}.pack()
                                               : *obj_id{.region = meta.region_count + 1}.pack();
        } else {
            w_hi = std::get< snapshot_trailer >(*obj).w_hi;
            next = LAST_OBJ_ID;
        }
    }
    EXPECT_EQ(w_hi, 5);
    // Completed against W_hi = W, so the gate is the committed prefix itself and the data reads back at once; the
    // trailer's real W_hi (5) gates reads until slots 4 and 5 are fetched and committed.
    auto const st = dev->complete_snapshot_install(meta, meta.tuple.data_watermark, *p, false /* control_only */);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_FALSE(dev->snapshot_installing());
    EXPECT_EQ(dev->commit_lsn(), 3);
    EXPECT_EQ(dev->last_append_lsn(), std::max< int64_t >(3, meta.tuple.sync_watermark));
    EXPECT_EQ(dev->term(), 7u) << "the donor's session, merged";
    EXPECT_EQ(dev->read_gate(), 3);
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        EXPECT_TRUE(reads_back(*receiver, hdr, 3 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }

    // A restart in the middle of an install comes back behind the barrier.
    ASSERT_TRUE(dev->begin_snapshot_install(std::chrono::seconds(10), 100));
    g_helper->restart();
    auto again = hb()->get_volume(recv_id);
    ASSERT_TRUE(again);
    ASSERT_TRUE(wait_until([&again] { return (*again)->craft_dev() != nullptr; }));
    EXPECT_TRUE((*again)->craft_dev()->snapshot_installing()) << "offline until the install completes";
    EXPECT_FALSE(reads_back(*again, hdr, 3, 0));
    remove(recv_id);
    remove(donor_id);
}

// A region's batches replace blocks freed only at its checkpoint. One whose write runs out of space before then frees
// what the region replaced so far (the index made durable first) and writes again, rather than failing until the
// replica is stuck behind its barrier.
TEST_F(CraftVolumeTest, ABatchOutOfSpaceFreesWhatItsRegionReplacedAndWritesAgain) {
    using namespace homeblocks::craft_snapshot;
    auto info = craft_vol_info("craft_vol_snap_space");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const dev = (*vol)->craft_dev_ref();
    ASSERT_TRUE(dev->begin_snapshot_install(std::chrono::seconds(10), 1));
    auto const batch = [](uint8_t fill) {
        region_batch b{.region = 1, .batch = 1, .start = 0, .end = 4, .last_in_region = false, .lba_size = k_page};
        b.data.assign(4 * k_page, fill);
        for (lba_t l = 0; l < 4; ++l)
            b.lbas.push_back({.lba = l, .csum = crc16_t10dif(0x8005, b.data.data() + l * k_page, k_page)});
        return b;
    };
    ASSERT_TRUE(dev->install_snapshot_batch(batch('a')));
    EXPECT_FALSE(dev->has_snapshot_frees()) << "nothing was mapped";
    ASSERT_TRUE(dev->install_snapshot_batch(batch('b'))); // a resend: replaces what 'a' wrote
    EXPECT_TRUE(dev->has_snapshot_frees()) << "freed at the region's checkpoint";

    dev->fail_install_allocs_for_test(1);
    auto const st = dev->install_snapshot_batch(batch('c'));
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_FALSE(dev->has_snapshot_frees()) << "freed after a checkpoint, then written again";

    snapshot_meta meta{.raft_idx = 1, .tuple = control_tuple{.data_watermark = -1}, .lba_size = k_page};
    ASSERT_TRUE(dev->complete_snapshot_install(meta, -1, -1, false /* control_only */));
    remove(id);
}

// A snapshot whose W is below the receiver's own commit_lsn installs control only (resync.md 4.9, requirement 4): the
// receiver keeps its certified data and commit_lsn, merges the newer session, drops its journal above the commit and
// gates reads up to its own pre-install last_append_lsn P.
TEST_F(CraftVolumeTest, AnOlderSnapshotInstallsControlOnly) {
    using namespace homeblocks::craft_snapshot;
    auto info = craft_vol_info("craft_vol_snap_control_only");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 6; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    commit_sync(*vol, 3 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, 1001 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->commit_lsn() == 3; }));
    auto const dev = (*vol)->craft_dev_ref();

    // A donor whose data trails this member's: W = 1, with a newer session, an aborted login before it, and a login
    // poll's fence above it.
    snapshot_meta meta{.raft_idx = 2000, .lba_size = k_page};
    meta.tuple = control_tuple{.session_term = 9,
                               .client_token = 77,
                               .fence_term = 10,
                               .aborted_upto = 8,
                               .data_watermark = 1,
                               .sync_watermark = 1,
                               .logins = {{7, -1}, {9, 1}}};
    meta.digest = tuple_digest(meta.tuple);
    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), meta.raft_idx);
    ASSERT_TRUE(p);
    EXPECT_EQ(*p, 5);
    auto const st = dev->complete_snapshot_install(meta, -1, *p, true /* control_only */);
    ASSERT_TRUE(st) << st.error().message();
    EXPECT_EQ(dev->commit_lsn(), 3) << "certified data is never rolled back";
    EXPECT_EQ(dev->last_append_lsn(), 3) << "slots 4 and 5 aren't certified: not fetched";
    EXPECT_EQ(dev->term(), 9u) << "the newer session, merged";
    EXPECT_EQ(dev->aborted_upto(), 8u) << "the abort the snapshot covers is final here too";
    EXPECT_EQ(dev->fence_term(), 10u) << "the unfinished login's fence: its outcome follows L in the log";
    EXPECT_EQ(dev->read_gate(), 5) << "gated up to P: slots 4 and 5 were acked here and dropped";
    craft::client_hdr const hdr9{9, -1, -1};
    EXPECT_FALSE(reads_back(*vol, hdr9, 3, 0)) << "not readable until commit_lsn reaches the gate";
    remove(id);
}

// The device proposes through its own RAFT group, and again after a restart: a resolution the client asks for commits a
// SyncRSCommitLSN, which the partition has applied, its slots committed to the index, when the resolution returns.
TEST_F(CraftVolumeTest, RequestResolutionCommitsThroughTheGroup) {
    auto info = craft_vol_info("craft_vol_resolution");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }

    auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, 2 /* upto */));
    ASSERT_TRUE(res) << res.error().message();
    EXPECT_EQ(res->resolved_upto, 2);
    EXPECT_TRUE(res->empty_slots.empty());
    EXPECT_EQ((*vol)->craft_dev()->commit_lsn(), 2);
    for (int64_t dlsn = 0; dlsn < 3; ++dlsn) {
        EXPECT_TRUE(reads_back(*vol, hdr, 2 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }

    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_TRUE(wait_until(
        [&id] {
            auto const rd = group(id);
            return rd != nullptr && rd->is_leader();
        },
        std::chrono::seconds(60)));
    auto const w = write_slot(*again, hdr, 3);
    ASSERT_TRUE(w) << w.error().message();
    auto const res2 = homeblocks::detail::sync_get(homeblocks::request_resolution(*again, hdr, 3 /* upto */));
    ASSERT_TRUE(res2) << res2.error().message();
    EXPECT_EQ(res2->resolved_upto, 3);
    EXPECT_EQ((*again)->craft_dev()->commit_lsn(), 3);
    remove(id);
}

// A restart keeps the blocks of every live slot allocated: those at or below the durable commit frontier, which the
// allocator kept from their write, and those above it, which the recovery commits again. They read back after new
// writes that the restarted allocator serves.
TEST_F(CraftVolumeTest, RestartKeepsTheBlocksOfLiveSlots) {
    // A checkpoint at every commit, so the frontier moves past the slots committed below.
    auto const interval = HB_DYNAMIC_CONFIG(sync_rs_commit_lsn_interval);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) { s.sync_rs_commit_lsn_interval = 1; });
    auto info = craft_vol_info("craft_vol_live_blocks");
    auto const id = info.id;
    auto vol = create(std::move(info));
    HB_SETTINGS_FACTORY().modifiable_settings([interval](auto& s) { s.sync_rs_commit_lsn_interval = interval; });
    ASSERT_TRUE(vol);
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        auto const w = write_slot(*vol, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    // Slots 0 and 1 go to the index, and the frontier past them; 2 and 3 stay in the journal.
    auto const res = homeblocks::detail::sync_get(homeblocks::request_resolution(*vol, hdr, 1 /* upto */));
    ASSERT_TRUE(res) << res.error().message();
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->persisted_durable_commit() >= 1; }));

    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_TRUE(wait_until(
        [&id] {
            auto const rd = group(id);
            return rd != nullptr && rd->is_leader();
        },
        std::chrono::seconds(60)));
    // Slots 0 and 1's blocks, as the index holds them, and 2 and 3's, as the journal does.
    for (int64_t dlsn = 0; dlsn < 2; ++dlsn) {
        index_kv_list_t kvs;
        ASSERT_TRUE((*again)->indx_table()->read_from_index(dlsn, dlsn, kvs));
        ASSERT_EQ(kvs.size(), 1u) << "slot " << dlsn;
        EXPECT_TRUE(homestore::data_service().is_blk_alloced(kvs[0].second.blkid())) << "slot " << dlsn;
    }
#ifdef _PRERELEASE
    for (int64_t dlsn = 2; dlsn < 4; ++dlsn) {
        auto const slot = homeblocks::detail::sync_get((*again)->craft_dev()->journal_slot_for_test(dlsn));
        ASSERT_TRUE(slot) << slot.error().message();
        auto pieces = slot->blkid.iterate();
        while (auto const piece = pieces.next()) {
            EXPECT_TRUE(homestore::data_service().is_blk_alloced(*piece)) << "slot " << dlsn;
        }
    }
#endif
    for (int64_t dlsn = 4; dlsn < 12; ++dlsn) {
        auto const w = write_slot(*again, hdr, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        EXPECT_TRUE(reads_back(*again, hdr, 3 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }
    remove(id);
}

#ifdef _PRERELEASE
// A journal that never replays at a restart: the partition's device can't come, and the entries committed meanwhile
// can't be saved. The partition is faulted for good, its record marked before init ends, so a restart whose journal
// replays faults it again rather than bring it back from a record that lacks them.
TEST_F(CraftVolumeTest, AJournalThatNeverReplaysFaultsThePartitionForGood) {
    auto info = craft_vol_info("craft_vol_unreplayed");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));

    lose_journal_replay(id);
    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    EXPECT_EQ((*again)->craft_dev(), nullptr) << "a device without its journal";
    // Its CRAFT ops fail as a faulted partition's do, not as those of a volume without a CRAFT backend.
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    auto const alive = homeblocks::detail::sync_get(homeblocks::keep_alive(*again, hdr));
    ASSERT_FALSE(alive);
    EXPECT_EQ(alive.error(), make_error_condition(volume_error::INTERNAL_ERROR));
    auto records = std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst())->read_craft_state_records();
    ASSERT_TRUE(records.contains(id));
    auto const loaded = make_homestore_state_store(id, std::move(records.at(id)))->load();
    ASSERT_FALSE(loaded) << "its record isn't marked faulted";
    EXPECT_EQ(loaded.error(), std::make_error_condition(std::errc::state_not_recoverable));

    g_helper->restart();
    again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_NE((*again)->craft_dev(), nullptr) << "its journal replays again";
    EXPECT_TRUE((*again)->craft_dev()->is_faulted());
    remove(id);
}

// A state record with no volume here (none should be left: a volume removes its record before its superblock) is
// removed at boot. Left in place, a later create of the same volume would write a second record for it, and every boot
// after that would refuse the two.
TEST_F(CraftVolumeTest, AStateRecordWithoutItsVolumeIsRemovedAtBoot) {
    auto info = craft_vol_info("craft_vol_orphan_record");
    auto const id = info.id;
    auto orphan = make_homestore_state_store(id, homestore::superblk< craft_state_sb_t >{craft_state_meta_name});
    ASSERT_TRUE(homeblocks::detail::sync_get(orphan->persist(CraftDurableState{})));
    orphan.reset();
    ASSERT_TRUE(state_records().contains(id));

    g_helper->restart();
    EXPECT_FALSE(state_records().contains(id));

    // The volume created afterwards writes a record of its own (a login persists it), which the next boot reads.
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    EXPECT_TRUE(state_records().contains(id));
    remove(id);
}

// A RAFT entry a checkpoint covers is never replayed after a restart. One that hasn't applied yet survives in the
// partition's durable state, which the checkpoint saves with it, and the restart applies it from there.
TEST_F(CraftVolumeTest, CheckpointKeepsAnEntryThatHasNotApplied) {
    auto info = craft_vol_info("craft_vol_checkpoint");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto* const dev = (*vol)->craft_dev();
    dev->pause_apply();
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */); // never delivered again
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::cp_mgr().trigger_cp_flush(true /* force */)));
    EXPECT_EQ(dev->term(), 0u) << "applied before the checkpoint";
    // Saved by this checkpoint, not only by the shutdown's below: a crash now would find it too.
    auto records = std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst())->read_craft_state_records();
    ASSERT_TRUE(records.contains(id));
    auto const image = make_homestore_state_store(id, std::move(records.at(id)))->load();
    ASSERT_TRUE(image && *image);
    ASSERT_EQ((*image)->pending.size(), 1u);
    EXPECT_EQ((*image)->pending[0].type, CraftEntryType::InternalLogin);
    EXPECT_EQ((*image)->pending[0].term, 7u);

    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_NE((*again)->craft_dev(), nullptr);
    ASSERT_TRUE(wait_until([&again] { return (*again)->craft_dev()->term() == 7; }));
    EXPECT_EQ((*again)->craft_dev()->client_token(), 42u);
    remove(id);
}
#endif

// The group is destroyed (here directly; by the partition's removal or a create rollback in practice): each member's
// replica follows it, through on_destroy, and its durable state record with it.
TEST_F(CraftVolumeTest, GroupDestroyRemovesReplica) {
    auto info = craft_vol_info("craft_vol_group_destroy");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
#ifdef _PRERELEASE
    ASSERT_TRUE(state_records().contains(id));
#endif
    // A CRAFT op the replica serves until then, in the session: it changes nothing.
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    auto alive = homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr));
    ASSERT_TRUE(alive) << alive.error().message();
    auto const rd = group(id); // held: the reaper may remove the group from HomeStore before the proposal below
    auto const proposer = make_homestore_raft_proposer(rd, g_helper->svc_id());
    ASSERT_TRUE(wait_until([&proposer] { return proposer->is_leader(); }));

    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
    // From the destroy on, not only once the reaper removes the replica, its CRAFT ops are refused.
    auto early = homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr));
    ASSERT_FALSE(early);
    EXPECT_EQ(early.error(), std::errc::operation_not_supported);
    // So are its peers' polls, which would otherwise count it toward a login's quorum.
    auto const poll = homeblocks::detail::sync_get(serve_peer_poll(
        *vol, craft::peer::encode_get_rs_commit_lsn_req(craft::peer_ctx{.partition_id = id}, /*is_login=*/true)));
    ASSERT_FALSE(poll);
    EXPECT_EQ(poll.error(), std::errc::operation_not_supported);
    // Nor does a proposer read the group's RAFT server anymore, which the reaper frees: the device's watchdog, or a
    // resolution resuming from an await, still asks until the volume's destroy stops it.
    EXPECT_FALSE(proposer->is_leader());
    EXPECT_TRUE(proposer->voters().empty());
    // And a proposal on the group fails at once, as the replica not serving: HomeStore drops one on a group that isn't
    // active without telling its proposer, which would wait out its deadline (on a thread, so the test can time it).
    auto refusal = std::make_shared< std::promise< status > >();
    auto refused = refusal->get_future();
    std::thread([rd, refusal] { refusal->set_value(propose_sync(rd, 1, 7, 7, {})); }).detach();
    ASSERT_EQ(refused.wait_for(std::chrono::seconds{5}), std::future_status::ready) << "the proposal waits";
    auto const proposed = refused.get();
    ASSERT_FALSE(proposed);
    EXPECT_EQ(proposed.error(), make_error_condition(volume_error::OFFLINE));

    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
    EXPECT_FALSE(proposer->is_leader()) << "after the reaper";

    // The replica's CRAFT device went with it: a CRAFT op through a handle kept from before is refused.
    EXPECT_EQ((*vol)->craft_dev(), nullptr);
    auto late = homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr));
    ASSERT_FALSE(late);
    EXPECT_EQ(late.error(), std::errc::operation_not_supported);
#ifdef _PRERELEASE
    EXPECT_FALSE(state_records().contains(id));
#endif
}

// Same, but the node restarts right after the destroy committed: whether the reaper ran first (on_destroy) or HomeStore
// dropped the destroy-pending group at load (no on_destroy, and the volume no device), the replica is removed, and its
// durable state record with it.
TEST_F(CraftVolumeTest, GroupDestroyedAcrossRestartRemovesReplica) {
    auto info = craft_vol_info("craft_vol_destroy_restart");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
#ifdef _PRERELEASE
    ASSERT_TRUE(state_records().contains(id));
#endif

    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
    g_helper->restart();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
#ifdef _PRERELEASE
    EXPECT_FALSE(state_records().contains(id));
#endif
}

#ifdef _PRERELEASE
// A checkpoint while a replica is being destroyed doesn't save its state: its record is gone, and the store refuses a
// write after that, which would stop the process. Held here between the record's removal and the device's release.
TEST_F(CraftVolumeTest, ACheckpointSkipsAReplicaBeingDestroyed) {
    auto info = craft_vol_info("craft_vol_destroy_checkpoint");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    ASSERT_TRUE(state_records().contains(id));

    g_helper->set_retval_flip("craft_destroy_delay_ms", 5000 /* ms */);
    ASSERT_TRUE(wait_until([&id] {
        auto const rd = group(id);
        return rd != nullptr && rd->is_leader();
    }));
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
    ASSERT_TRUE(wait_until([&id] { return !state_records().contains(id); })) << "the destroy didn't remove the record";
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::cp_mgr().trigger_cp_flush(true /* force */)));
    EXPECT_FALSE(state_records().contains(id)) << "the checkpoint saved it again";
    g_helper->remove_flip("craft_destroy_delay_ms");
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
}
#endif

// The group's last RAFT snapshot outlives a restart: nuraft reads it back as the group rejoins, and as a leader needs
// it for a member behind the log compaction. Its record goes with the group.
TEST_F(CraftVolumeTest, TheGroupsSnapshotSurvivesARestart) {
    auto info = craft_vol_info("craft_vol_snapshot");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    ASSERT_TRUE(wait_until([&id] {
        auto const rd = group(id);
        return rd && rd->is_leader();
    }));
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    int64_t lsn;
    {
        auto const rd = group(id);
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        ASSERT_TRUE(wait_until([&rd] { return rd->get_listener()->last_snapshot() != nullptr; }));
        lsn = rd->get_listener()->last_snapshot()->get_lsn();
    }

    g_helper->restart();
    auto const again = group(id);
    ASSERT_NE(again, nullptr);
    auto const restored = again->get_listener()->last_snapshot();
    ASSERT_NE(restored, nullptr);
    EXPECT_EQ(restored->get_lsn(), lsn);

    remove(id);
    EXPECT_FALSE(std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst())->craft_snapshot(id));
}

// A receive record found at a restart (HomeBlocksImpl::on_init_complete()), on a real partition whose group has a
// snapshot at L. Each case saves the record a receiver would have left, restarts, and checks what comes back.
class CraftSnapshotReceiveRestartTest : public CraftVolumeTest {
public:
    HomeBlocksImpl* impl() { return std::dynamic_pointer_cast< HomeBlocksImpl >(g_helper->inst()).get(); }

    // A partition with a session (term 7) and a group snapshot taken after it; returns the snapshot's lsn.
    int64_t partition_with_a_snapshot(volume_id_t const& id) {
        EXPECT_TRUE(wait_until([&id] {
            auto const rd = group(id);
            return rd && rd->is_leader();
        }));
        auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
        EXPECT_TRUE(login) << login.error().message();
        auto const rd = group(id);
        rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
        EXPECT_TRUE(wait_until([&rd] { return rd->get_listener()->last_snapshot() != nullptr; }));
        return rd->get_listener()->last_snapshot()->get_lsn();
    }

    // The record a control-only install at `l` leaves once every object is in, with this replica's own tuple.
    HomeBlocksImpl::craft_snapshot_receive received(volume_id_t const& id, CraftReplDev& dev, int64_t l, int64_t p) {
        using namespace homeblocks::craft_snapshot;
        snapshot_meta meta{.raft_idx = l, .tuple = dev.capture_snapshot_tuple(), .lba_size = k_page};
        meta.digest = tuple_digest(meta.tuple);
        HomeBlocksImpl::craft_snapshot_receive rec;
        rec.meta = encode(meta);
        rec.hdr.group_id = id;
        rec.hdr.raft_idx = l;
        rec.hdr.p = p;
        rec.hdr.next_region = 1;
        rec.hdr.control_only = 1;
        rec.hdr.meta_len = static_cast< uint32_t >(rec.meta.size());
        return rec;
    }

    volume_handle restarted(volume_id_t const& id) {
        g_helper->restart();
        auto vol = hb()->get_volume(id);
        EXPECT_TRUE(vol);
        EXPECT_TRUE(wait_until([&vol] { return (*vol)->craft_dev() != nullptr; }));
        return *vol;
    }
};

// Every object received and the snapshot's context saved, but the install not completed: nuraft won't send that
// snapshot again, so the restart completes it behind its barrier, then removes the record.
TEST_F(CraftSnapshotReceiveRestartTest, AReceivedInstallCompletesAfterTheRestart) {
    auto info = craft_vol_info("craft_vol_recv_complete");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto const dev = (*vol)->craft_dev_ref();
    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), l);
    ASSERT_TRUE(p) << p.error().message();
    impl()->save_craft_snapshot_receive(received(id, *dev, l, *p));

    auto const again = restarted(id);
    ASSERT_TRUE(wait_until([&] { return !impl()->has_craft_snapshot_receive(id); })) << "the record stays";
    EXPECT_FALSE(again->craft_dev()->snapshot_installing()) << "completed behind its barrier";
    EXPECT_EQ(again->craft_dev()->term(), 7u);
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    auto const w = write_slot(again, hdr, 0);
    EXPECT_TRUE(w) << w.error().message();
    remove(id);
}

// A record whose snapshot the barrier doesn't name: a later install saved its barrier, and the restart came before it
// replaced the record. Completing the record would rebase the replica on its older snapshot: it is removed, and the
// replica stays behind the later install's barrier, which nuraft sends again.
TEST_F(CraftSnapshotReceiveRestartTest, ARecordAnotherBarrierSupersededIsRemovedNotCompleted) {
    auto info = craft_vol_info("craft_vol_recv_superseded");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto const dev = (*vol)->craft_dev_ref();
    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), l);
    ASSERT_TRUE(p) << p.error().message();
    impl()->save_craft_snapshot_receive(received(id, *dev, l, *p));
    ASSERT_TRUE(dev->begin_snapshot_install(std::chrono::seconds(10), l + 1000)); // the later install's barrier

    auto const again = restarted(id);
    ASSERT_TRUE(wait_until([&] { return !impl()->has_craft_snapshot_receive(id); })) << "the stale record stays";
    EXPECT_TRUE(again->craft_dev()->snapshot_installing()) << "completed on another install's barrier";
    EXPECT_EQ(again->craft_dev()->install_raft_idx(), l + 1000);
    remove(id);
}

// A full install whose regions are all in but whose trailer isn't: the restart doesn't complete it, though nuraft
// has the snapshot, because the trailer's W_hi bounds the fuzzy regions (without it the read gate would open below
// them). Once the trailer is recorded, the next restart completes it.
TEST_F(CraftSnapshotReceiveRestartTest, AFullInstallWithoutItsTrailerIsNotCompletedAtTheRestart) {
    auto info = craft_vol_info("craft_vol_recv_no_trailer");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto const dev = (*vol)->craft_dev_ref();
    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), l);
    ASSERT_TRUE(p) << p.error().message();
    auto rec = received(id, *dev, l, *p);
    rec.hdr.control_only = 0; // no regions (total_lbas 0): next_region 1 is past the last
    ASSERT_EQ(rec.hdr.w_hi, homeblocks::craft_snapshot::snapshot_receive_sb_t::k_no_trailer);
    impl()->save_craft_snapshot_receive(rec);

    auto again = restarted(id);
    std::this_thread::sleep_for(std::chrono::seconds(2)); // the worker's first passes, had it any
    EXPECT_TRUE(impl()->has_craft_snapshot_receive(id));
    EXPECT_TRUE(again->craft_dev()->snapshot_installing()) << "completed without its trailer";

    rec.hdr.w_hi = *p;
    impl()->save_craft_snapshot_receive(rec);
    again = restarted(id);
    ASSERT_TRUE(wait_until([&] { return !impl()->has_craft_snapshot_receive(id); })) << "the record stays";
    EXPECT_FALSE(again->craft_dev()->snapshot_installing());
    remove(id);
}

// A record whose completion was durable before the restart (apply_snapshot() never came): removed, nothing redone.
TEST_F(CraftSnapshotReceiveRestartTest, ACompletedRecordIsRemovedAtTheRestart) {
    auto info = craft_vol_info("craft_vol_recv_completed");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto rec = received(id, *(*vol)->craft_dev(), l, -1);
    rec.hdr.completed = 1;
    impl()->save_craft_snapshot_receive(rec);

    auto const again = restarted(id);
    ASSERT_TRUE(wait_until([&] { return !impl()->has_craft_snapshot_receive(id); })) << "the record stays";
    EXPECT_FALSE(again->craft_dev()->snapshot_installing());
    remove(id);
}

// A group snapshot record written before the upgrade (version 1: no meta_len, no meta) still loads, with exactly its
// context and no metadata, so the group restarts with its snapshot; the next snapshot rewrites it as version 2.
TEST_F(CraftSnapshotReceiveRestartTest, AVersion1SnapshotRecordLoadsAndIsRewrittenAsVersion2) {
    auto info = craft_vol_info("craft_vol_snap_v1");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto const v2 = impl()->craft_snapshot(id);
    ASSERT_TRUE(v2);
    ASSERT_FALSE(v2->meta.empty());
    std::vector< uint8_t > const ctx(v2->ctx.cbytes(), v2->ctx.cbytes() + v2->ctx.size());

    // The record as version 1 wrote it, in place of the version 2 one.
    impl()->remove_craft_snapshot(id);
    {
        homestore::superblk< craft_snapshot_sb_t > sb{craft_snapshot_meta_name};
        auto const header = craft_snapshot_sb_t::header_size(craft_snapshot_sb_t::k_version_v1);
        sb.create(static_cast< uint32_t >(header + ctx.size()));
        std::memset(sb.raw_buf()->bytes(), 0, header);
        sb->magic = craft_snapshot_sb_t::k_magic;
        sb->version = craft_snapshot_sb_t::k_version_v1;
        sb->group_id = id;
        sb->lsn = l;
        sb->ctx_len = static_cast< uint32_t >(ctx.size());
        std::memcpy(sb.raw_buf()->bytes() + header, ctx.data(), ctx.size()); // over where meta_len would be
        sb.write();
    }

    restarted(id);
    auto const v1 = impl()->craft_snapshot(id);
    ASSERT_TRUE(v1) << "a version 1 record loads";
    EXPECT_EQ(v1->lsn, l);
    ASSERT_EQ(v1->ctx.size(), ctx.size());
    EXPECT_EQ(std::memcmp(v1->ctx.cbytes(), ctx.data(), ctx.size()), 0) << "exactly its context";
    EXPECT_TRUE(v1->meta.empty()) << "version 1 has no metadata";
    auto const rd = group(id);
    ASSERT_TRUE(rd);
    ASSERT_NE(rd->get_listener()->last_snapshot(), nullptr);
    EXPECT_EQ(rd->get_listener()->last_snapshot()->get_lsn(), l) << "the group restarted with it";

    // The next snapshot rewrites it in the current version, and that reloads too.
    ASSERT_TRUE(wait_until([&rd] { return rd->is_leader(); }));
    auto const login = propose_login(id, 43 /* client_token */, 8 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    rd->trigger_snapshot_creation(rd->get_last_commit_lsn(), true /* wait_for_commit */);
    ASSERT_TRUE(wait_until([&rd, l] { return rd->get_listener()->last_snapshot()->get_lsn() > l; }));
    auto const rewritten = impl()->craft_snapshot(id);
    ASSERT_TRUE(rewritten);
    EXPECT_FALSE(rewritten->meta.empty());
    restarted(id);
    auto const reloaded = impl()->craft_snapshot(id);
    ASSERT_TRUE(reloaded);
    EXPECT_EQ(reloaded->lsn, rewritten->lsn);
    EXPECT_EQ(reloaded->meta, rewritten->meta) << "reloaded as version 2";
    remove(id);
}

// A transfer whose context wasn't saved (the group's snapshot is older than its L) isn't completed at the restart:
// nuraft sends that snapshot again, and the receiver resumes it. Meanwhile the replica stays behind its barrier and
// refuses I/O. A completion attempt with a record other than the one saved (a newer transfer's) leaves it alone.
TEST_F(CraftSnapshotReceiveRestartTest, AnInstallNuraftSendsAgainStaysBehindItsBarrier) {
    auto info = craft_vol_info("craft_vol_recv_resume");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto const dev = (*vol)->craft_dev_ref();
    auto const p = dev->begin_snapshot_install(std::chrono::seconds(10), l + 1000);
    ASSERT_TRUE(p) << p.error().message();
    auto const rec = received(id, *dev, l + 1000, *p); // a snapshot past the one the group saved
    impl()->save_craft_snapshot_receive(rec);

    auto const again = restarted(id);
    std::this_thread::sleep_for(std::chrono::seconds(2)); // the worker's first passes, had it any
    EXPECT_TRUE(impl()->has_craft_snapshot_receive(id));
    EXPECT_TRUE(again->craft_dev()->snapshot_installing());
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    EXPECT_FALSE(write_slot(again, hdr, 0)) << "the barrier admits no write";

    // Another transfer's record, as one that replaced it would be: not this completion's.
    auto other = rec;
    other.hdr.p = rec.hdr.p + 1;
    auto obj = homeblocks::craft_snapshot::decode(rec.meta.data(), rec.meta.size());
    ASSERT_TRUE(obj);
    auto const meta = std::get< homeblocks::craft_snapshot::snapshot_meta >(*obj);
    EXPECT_TRUE(impl()->finish_received_snapshot_install(id, other, meta)) << "done with: left to the listener";
    EXPECT_TRUE(again->craft_dev()->snapshot_installing());
    EXPECT_TRUE(impl()->has_craft_snapshot_receive(id));
    remove(id);
}

// A replica created for an install whose barrier wasn't saved yet (k_volume_pending) is empty: the restart holds it
// behind the barrier before it's published, so a client never takes it for the volume.
TEST_F(CraftSnapshotReceiveRestartTest, AReplicaCreatedForAnInstallComesBackHeld) {
    auto info = craft_vol_info("craft_vol_recv_pending");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto const l = partition_with_a_snapshot(id);
    auto rec = received(id, *(*vol)->craft_dev(), l + 1000, -1);
    rec.hdr.next_region = homeblocks::craft_snapshot::snapshot_receive_sb_t::k_volume_pending;
    rec.hdr.control_only = 0;
    impl()->save_craft_snapshot_receive(rec);

    auto const again = restarted(id);
    EXPECT_TRUE(again->craft_dev()->snapshot_installing()) << "published without its barrier";
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    EXPECT_FALSE(write_slot(again, hdr, 0)) << "the barrier admits no write";
    EXPECT_TRUE(impl()->has_craft_snapshot_receive(id));
    remove(id);
}

// After the partition's delete commits, its replica stays until HomeStore's reaper runs on_destroy (a minute in
// production, a second here). A create retry in that window must not return it as created.
TEST_F(CraftVolumeTest, CreateRetryWhileGroupIsDestroyedIsInProgress) {
    auto const info = craft_vol_info("craft_vol_retry_destroyed");
    auto const id = info.id;
    ASSERT_TRUE(create(clone(info)));
    ASSERT_TRUE(homeblocks::detail::sync_get(hb()->remove_volume(id)));

    ASSERT_TRUE(hb()->get_volume(id)); // still here, waiting for the reaper
    auto retry = create(clone(info));
    ASSERT_FALSE(retry);
    EXPECT_EQ(retry.error(), std::errc::operation_in_progress);

    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
    ASSERT_TRUE(create(clone(info)));
}

// remove_volume deletes the partition: its DeleteVolume commits in the group and every member leaves the group as it
// applies it, so the replica refuses CRAFT ops at once; the replica, its state record and the group go when HomeStore's
// reaper runs (a second here). From then on it is not found, as is a volume this node never had.
TEST_F(CraftVolumeTest, RemoveVolumeDeletesThePartition) {
    auto info = craft_vol_info("craft_vol_delete");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));
    craft::client_hdr const hdr{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    ASSERT_TRUE(homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr)));

    auto const deletes = g_helper->partitions_deleted();
    auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_TRUE(deleted) << deleted.error().message();
    EXPECT_EQ(g_helper->partitions_deleted(), deletes + 1);
    if (auto const rd = group(id)) { EXPECT_TRUE(is_going_away(*rd)) << "left before the reaper runs"; }
    if (auto const st = hb()->get_status(id); st && st->raft) {
        EXPECT_NE(st->raft->stage, "ACTIVE");
        EXPECT_TRUE(st->raft->members.empty()) << "nothing read from the group's RAFT server";
    }
    // A second DeleteVolume of the group (two deletes appended before the first committed) changes nothing.
    DeleteVolumePayload duplicate{DeleteVolumePayload::VERSION};
    std::dynamic_pointer_cast< HomeBlocksImpl >(hb())->on_delete_volume_commit(
        id, 1000 /* lsn */, sisl::blob{reinterpret_cast< uint8_t* >(&duplicate), sizeof(duplicate)});
    EXPECT_EQ(g_helper->partitions_deleted(), deletes + 1);
    // A purge of the partition while its group is on its way out has nothing left to do.
    auto const purges = g_helper->partitions_purged();
    auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
    ASSERT_TRUE(purged) << purged.error().message();
    EXPECT_EQ(g_helper->partitions_purged(), purges);
    auto const early = homeblocks::detail::sync_get(homeblocks::keep_alive(*vol, hdr));
    ASSERT_FALSE(early);
    EXPECT_EQ(early.error(), std::errc::operation_not_supported);
    auto const again = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_FALSE(again);
    EXPECT_EQ(again.error(), make_error_condition(volume_error::UNKNOWN_VOLUME));

    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
#ifdef _PRERELEASE
    EXPECT_FALSE(state_records().contains(id));
#endif
    auto const after = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_FALSE(after);
    EXPECT_EQ(after.error(), make_error_condition(volume_error::UNKNOWN_VOLUME));
    auto const unknown = homeblocks::detail::sync_get(hb()->remove_volume(craft_vol_info("craft_vol_never").id));
    ASSERT_FALSE(unknown);
    EXPECT_EQ(unknown.error(), make_error_condition(volume_error::UNKNOWN_VOLUME));
}

// The node restarts right after a delete: the replica is removed at boot, whether the reaper ran before the shutdown or
// HomeStore dropped the destroy-pending group at load.
TEST_F(CraftVolumeTest, ADeletedPartitionIsRemovedAcrossARestart) {
    auto info = craft_vol_info("craft_vol_delete_restart");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    commit_login(*vol, 42 /* client_token */, 7 /* term */, 1000 /* raft_lsn */);
    ASSERT_TRUE(wait_until([&vol] { return (*vol)->craft_dev()->term() == 7; }));

    auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_TRUE(deleted) << deleted.error().message();
    g_helper->restart();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
#ifdef _PRERELEASE
    EXPECT_FALSE(state_records().contains(id));
#endif
}

// Right after a restart the group may still be electing its leader, or not be active yet: a delete then answers
// NOT_LEADER or OFFLINE, nothing proposed, and is resent, as OM resends it. Once the group leads, it deletes.
TEST_F(CraftVolumeTest, ADeleteRightAfterARestartIsResentUntilTheGroupLeads) {
    auto info = craft_vol_info("craft_vol_delete_electing");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    g_helper->restart();
    auto const electing = [](status const& st) {
        return !st &&
            (st.error() == craft::make_error_condition(craft::craft_error::NOT_LEADER) ||
             st.error() == make_error_condition(volume_error::OFFLINE));
    };
    auto deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    for (auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
         electing(deleted) && std::chrono::steady_clock::now() < deadline;) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    }
    ASSERT_TRUE(deleted) << deleted.error().message();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A malformed DeleteVolume entry (here a key of another size) deletes nothing: the group and its replica stay.
TEST_F(CraftVolumeTest, AMalformedDeleteVolumeEntryIsIgnored) {
    auto info = craft_vol_info("craft_vol_delete_malformed");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    std::vector< uint8_t > key{DeleteVolumePayload::VERSION, 0};
    auto msg = make_craft_message(CraftEntryType::DeleteVolume, 0 /* no request */,
                                  sisl::blob{key.data(), static_cast< uint32_t >(key.size())});
    ASSERT_TRUE(
        homeblocks::detail::sync_get(group(id)->propose(sisl::blob{msg.data(), static_cast< uint32_t >(msg.size())})));
    // Applied in log order: once the login after it applied, so did the malformed entry.
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    auto const rd = group(id);
    ASSERT_NE(rd, nullptr);
    EXPECT_FALSE(is_going_away(*rd));
    EXPECT_NE((*vol)->craft_dev(), nullptr);
    remove(id);
}

// purge_volume drops this node's copy of a partition without a RAFT round: it leaves the group here, and the replica
// goes as the group is reaped. partition_ids() lists the partition until it is dropped; purging what this node doesn't
// hold answers UNKNOWN_VOLUME.
TEST_F(CraftVolumeTest, PurgeDropsThePartitionHere) {
    auto info = craft_vol_info("craft_vol_purge");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto const listed = [this, &id] {
        auto const ids = hb()->partition_ids().value();
        return std::ranges::find(ids, id) != ids.end();
    };
    EXPECT_TRUE(listed());

    auto const purges = g_helper->partitions_purged();
    auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
    ASSERT_TRUE(purged) << purged.error().message();
    EXPECT_EQ(g_helper->partitions_purged(), purges + 1);
    EXPECT_FALSE(listed()) << "a partition being dropped";
    auto const twice = homeblocks::detail::sync_get(hb()->purge_volume(id));
    ASSERT_TRUE(twice) << "its group is on its way out: purged already";
    EXPECT_EQ(g_helper->partitions_purged(), purges + 1);
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
    auto const again = homeblocks::detail::sync_get(hb()->purge_volume(id));
    ASSERT_FALSE(again);
    EXPECT_EQ(again.error(), make_error_condition(volume_error::UNKNOWN_VOLUME));
}

#ifdef _PRERELEASE
// A group without a replica here (its create failed here and was never rolled back) is listed among the partitions
// this node holds, though not among its volumes, and is purged like any.
TEST_F(CraftVolumeTest, AGroupWithoutAReplicaIsListedAndPurged) {
    auto const info = craft_vol_info("craft_vol_purge_no_replica");
    auto const id = info.id;
    g_helper->set_flip_point("craft_create_volume_apply_error", 1);
    g_helper->set_flip_point("craft_create_volume_no_rollback", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_apply_error");
    g_helper->remove_flip("craft_create_volume_no_rollback");
    auto const has = [](std::vector< volume_id_t > const& ids, volume_id_t const& id) {
        return std::ranges::find(ids, id) != ids.end();
    };
    EXPECT_TRUE(has(hb()->partition_ids().value(), id));
    EXPECT_FALSE(has(hb()->volume_ids(), id));

    auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
    ASSERT_TRUE(purged) << purged.error().message();
    ASSERT_TRUE(wait_for_group_gone(id));
    EXPECT_FALSE(has(hb()->partition_ids().value(), id));
}

// Two deletes of one partition at once. One is held between its check and its proposal; the other commits and applies
// meanwhile. By the time the held one wakes, the group is leaving, or reaped already (the reaper runs every second
// here): HomeStore refuses its proposal (a reaped group's stage is checked before its RAFT server, which is gone), and
// it answers not found, not an error; the partition is deleted once.
TEST_F(CraftVolumeTest, TwoDeletesAtOnceAnswerDeletedAndNotFound) {
    auto info = craft_vol_info("craft_vol_delete_twice");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto const deletes = g_helper->partitions_deleted();
    g_helper->set_retval_flip("craft_delete_volume_delay_ms", 3000 /* ms */); // whichever delete gets there first
    std::promise< status > other;
    auto deleting =
        std::thread([this, &id, &other] { other.set_value(homeblocks::detail::sync_get(hb()->remove_volume(id))); });
    auto const mine = homeblocks::detail::sync_get(hb()->remove_volume(id));
    deleting.join();
    g_helper->remove_flip("craft_delete_volume_delay_ms");
    auto const theirs = other.get_future().get();
    auto const not_found = [](status const& st) {
        return !st && st.error() == make_error_condition(volume_error::UNKNOWN_VOLUME);
    };
    EXPECT_TRUE((mine && not_found(theirs)) || (theirs && not_found(mine)))
        << "mine: " << (mine ? "ok" : mine.error().message())
        << ", theirs: " << (theirs ? "ok" : theirs.error().message());
    EXPECT_EQ(g_helper->partitions_deleted(), deletes + 1);
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A partition faulted for good (its journal never replayed at a restart) can still be deleted.
TEST_F(CraftVolumeTest, AFaultedPartitionCanBeDeleted) {
    auto info = craft_vol_info("craft_vol_delete_faulted");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    lose_journal_replay(id);
    g_helper->restart();
    auto again = hb()->get_volume(id);
    ASSERT_TRUE(again);
    ASSERT_EQ((*again)->craft_dev(), nullptr);
    ASSERT_TRUE(wait_until([&id] {
        auto const rd = group(id);
        return rd != nullptr && rd->is_leader();
    }));
    auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_TRUE(deleted) << deleted.error().message();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A group without a replica here (its create failed here and was never rolled back) is deleted like any partition.
TEST_F(CraftVolumeTest, AGroupWithoutAReplicaCanBeDeleted) {
    auto const info = craft_vol_info("craft_vol_delete_no_replica");
    auto const id = info.id;
    auto const without_replica = groups_without_replica();
    g_helper->set_flip_point("craft_create_volume_apply_error", 1);
    g_helper->set_flip_point("craft_create_volume_no_rollback", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_apply_error");
    g_helper->remove_flip("craft_create_volume_no_rollback");
    ASSERT_FALSE(hb()->get_volume(id));
    ASSERT_EQ(groups_without_replica(), without_replica + 1);
    ASSERT_TRUE(wait_until([&id] {
        auto const rd = group(id);
        return rd != nullptr && rd->is_leader();
    }));

    auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_TRUE(deleted) << deleted.error().message();
    ASSERT_TRUE(wait_for_group_gone(id));
    EXPECT_EQ(groups_without_replica(), without_replica);
}

// Two deletes of one partition appended before either applied: the first's apply is held between its check and its
// leave, so the second finds the group whole and proposes. Both commit, so both answer OK; the second's apply finds the
// group left and changes nothing. The partition is deleted once.
TEST_F(CraftVolumeTest, TwoDeletesAppendedTogetherDeleteOnce) {
    auto info = craft_vol_info("craft_vol_delete_appended_twice");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto const deletes = g_helper->partitions_deleted();
    auto const appended = group(id)->get_last_append_lsn();
    g_helper->set_retval_flip("craft_delete_volume_apply_delay_ms", 2000 /* ms */);
    std::promise< status > first;
    auto deleting =
        std::thread([this, &id, &first] { first.set_value(homeblocks::detail::sync_get(hb()->remove_volume(id))); });
    EXPECT_TRUE(wait_until([&id, appended] {
        auto const rd = group(id);
        return rd && rd->get_last_append_lsn() > appended;
    })); // not ASSERT: the thread must be joined
    auto const second = homeblocks::detail::sync_get(hb()->remove_volume(id));
    deleting.join();
    g_helper->remove_flip("craft_delete_volume_apply_delay_ms");
    auto const st = first.get_future().get();
    ASSERT_TRUE(st) << st.error().message();
    ASSERT_TRUE(second) << second.error().message();
    EXPECT_EQ(g_helper->partitions_deleted(), deletes + 1);
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A purge while a DeleteVolume applies here, held between its check and its leave: one of them leaves the group, the
// other finds it leaving (HomeStore's leave() takes one caller at a time). The partition is counted once, and the
// delete answers OK either way: its entry committed.
TEST_F(CraftVolumeTest, APurgeMeetingADeleteLeavesTheGroupOnce) {
    auto info = craft_vol_info("craft_vol_purge_meets_delete");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    auto const deletes = g_helper->partitions_deleted();
    auto const purges = g_helper->partitions_purged();
    auto const appended = group(id)->get_last_append_lsn();
    g_helper->set_retval_flip("craft_delete_volume_apply_delay_ms", 2000 /* ms */);
    std::promise< status > deleted;
    auto deleting = std::thread(
        [this, &id, &deleted] { deleted.set_value(homeblocks::detail::sync_get(hb()->remove_volume(id))); });
    EXPECT_TRUE(wait_until([&id, appended] {
        auto const rd = group(id);
        return rd && rd->get_last_append_lsn() > appended;
    }));                                                         // not ASSERT: the thread must be joined
    std::this_thread::sleep_for(std::chrono::milliseconds(200)); // its apply held by now, most likely
    auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
    deleting.join();
    g_helper->remove_flip("craft_delete_volume_apply_delay_ms");
    auto const st = deleted.get_future().get();
    ASSERT_TRUE(purged) << purged.error().message();
    auto const by_delete = g_helper->partitions_deleted() - deletes;
    auto const by_purge = g_helper->partitions_purged() - purges;
    EXPECT_EQ(by_delete + by_purge, 1) << "deleted " << by_delete << ", purged " << by_purge;
    EXPECT_TRUE(st) << st.error().message();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// Without a proposal deadline (craft_raft_propose_timeout_ms 0), a failed create's rollback is still bounded, by the
// create's own deadline: here the rollback's DeleteVolume applies only long after, and the create answers within that
// bound instead, its rollback left open.
TEST_F(CraftVolumeTest, ARollbackWithoutAProposalDeadlineIsBounded) {
    auto const info = craft_vol_info("craft_vol_bounded_rollback");
    auto const id = info.id;
    auto const create_ms = HB_DYNAMIC_CONFIG(craft_create_volume_timeout_ms);
    auto const propose_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_create_volume_timeout_ms = 1000;
        s.craft_raft_propose_timeout_ms = 0;
    });
    g_helper->set_retval_flip("craft_create_volume_apply_delay_ms", 2000 /* ms */);
    g_helper->set_retval_flip("craft_delete_volume_apply_delay_ms", 8000 /* ms */);
    auto const started = std::chrono::steady_clock::now();
    auto const failed = create(clone(info));
    auto const took_ms =
        std::chrono::duration_cast< std::chrono::milliseconds >(std::chrono::steady_clock::now() - started).count();
    HB_SETTINGS_FACTORY().modifiable_settings([create_ms, propose_ms](auto& s) {
        s.craft_create_volume_timeout_ms = create_ms;
        s.craft_raft_propose_timeout_ms = propose_ms;
    });
    g_helper->remove_flip("craft_create_volume_apply_delay_ms");
    g_helper->remove_flip("craft_delete_volume_apply_delay_ms");
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), std::errc::timed_out);
    EXPECT_LT(took_ms, 6000) << "the rollback waited for its DeleteVolume";
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A create timeout of 0 (the create gives up at once) leaves its rollback no time either, also without a proposal
// deadline: nothing is proposed, and the create answers at once rather than wait for a DeleteVolume. Here its
// CreateVolume applies late, and the replica it makes stays until the partition is deleted.
TEST_F(CraftVolumeTest, ARollbackWithAZeroCreateTimeoutDoesNotWait) {
    auto const info = craft_vol_info("craft_vol_zero_create_timeout");
    auto const id = info.id;
    auto const create_ms = HB_DYNAMIC_CONFIG(craft_create_volume_timeout_ms);
    auto const propose_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_create_volume_timeout_ms = 0;
        s.craft_raft_propose_timeout_ms = 0;
    });
    g_helper->set_retval_flip("craft_create_volume_apply_delay_ms", 2000 /* ms */);
    g_helper->set_retval_flip("craft_delete_volume_apply_delay_ms", 6000 /* ms */);
    auto const started = std::chrono::steady_clock::now();
    auto const failed = create(clone(info));
    auto const took_ms =
        std::chrono::duration_cast< std::chrono::milliseconds >(std::chrono::steady_clock::now() - started).count();
    HB_SETTINGS_FACTORY().modifiable_settings([create_ms, propose_ms](auto& s) {
        s.craft_create_volume_timeout_ms = create_ms;
        s.craft_raft_propose_timeout_ms = propose_ms;
    });
    g_helper->remove_flip("craft_create_volume_apply_delay_ms");
    g_helper->remove_flip("craft_delete_volume_apply_delay_ms");
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), std::errc::timed_out);
    EXPECT_LT(took_ms, 4000) << "the rollback waited for its DeleteVolume";
    // Its CreateVolume still applies: the replica is there, in a group nothing deleted.
    ASSERT_TRUE(wait_until([this, &id] { return bool(hb()->get_volume(id)); }));
    auto const deleted = homeblocks::detail::sync_get(hb()->remove_volume(id));
    ASSERT_TRUE(deleted) << deleted.error().message();
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
}

// A partition whose purge applied here isn't listed any more, also once HomeStore's reaper erased its group before the
// replica's removal started: the replica still holds the group, and its stage.
TEST_F(CraftVolumeTest, AReapedGroupsReplicaIsNotListed) {
    auto info = craft_vol_info("craft_vol_reaped_unlisted");
    auto const id = info.id;
    ASSERT_TRUE(create(std::move(info)));
    g_helper->set_retval_flip("craft_replica_removal_delay_ms", 3000 /* ms */);
    auto const purged = homeblocks::detail::sync_get(hb()->purge_volume(id));
    EXPECT_TRUE(purged) << purged.error().message();
    EXPECT_TRUE(wait_for_group_gone(id)); // not ASSERT: the removal must be waited for
    EXPECT_TRUE(hb()->get_volume(id)) << "its removal is held";
    auto const ids = hb()->partition_ids();
    EXPECT_TRUE(ids);
    bool const listed = ids && std::ranges::find(*ids, id) != ids->end();
    EXPECT_FALSE(listed) << "a partition purged here listed again";
    g_helper->remove_flip("craft_replica_removal_delay_ms");
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
}

// A create that times out, whose rollback times out too: its DeleteVolume may still commit. Here its CreateVolume
// applies past the create's deadline, and the rollback's DeleteVolume is held after it. A retry meanwhile answers
// operation_in_progress rather than hand back the replica the DeleteVolume then removes; once the group is gone, the
// volume is created anew.
TEST_F(CraftVolumeTest, ARetryAfterAnUnfinishedRollbackWaitsForTheGroup) {
    auto const info = craft_vol_info("craft_vol_unfinished_rollback");
    auto const id = info.id;
    auto const create_ms = HB_DYNAMIC_CONFIG(craft_create_volume_timeout_ms);
    auto const propose_ms = HB_DYNAMIC_CONFIG(craft_raft_propose_timeout_ms);
    HB_SETTINGS_FACTORY().modifiable_settings([](auto& s) {
        s.craft_create_volume_timeout_ms = 1000;
        s.craft_raft_propose_timeout_ms = 1000;
    });
    g_helper->set_retval_flip("craft_create_volume_apply_delay_ms", 2000 /* ms */);
    g_helper->set_retval_flip("craft_delete_volume_apply_delay_ms", 4000 /* ms */);
    auto const failed = create(clone(info));
    HB_SETTINGS_FACTORY().modifiable_settings([create_ms, propose_ms](auto& s) {
        s.craft_create_volume_timeout_ms = create_ms;
        s.craft_raft_propose_timeout_ms = propose_ms;
    });
    g_helper->remove_flip("craft_create_volume_apply_delay_ms");
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), std::errc::timed_out);
    // The late replica, while the rollback's DeleteVolume waits to apply.
    ASSERT_TRUE(wait_until([this, &id] { return bool(hb()->get_volume(id)); }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100)); // its apply done
    auto const retry = create(clone(info));
    ASSERT_FALSE(retry);
    EXPECT_EQ(retry.error(), std::errc::operation_in_progress);
    g_helper->remove_flip("craft_delete_volume_apply_delay_ms");
    ASSERT_TRUE(g_helper->wait_for_volumes_removed({id}, std::chrono::seconds(60)));
    ASSERT_TRUE(wait_for_group_gone(id));
    auto const anew = create(clone(info));
    ASSERT_TRUE(anew) << anew.error().message();
}
#endif

#ifdef _PRERELEASE
// A failed create rolls back: the group is destroyed and nothing remains, so the same volume can be created again.
// One failure after the group formed and before CreateVolume is proposed, one in the apply of a committed CreateVolume.
TEST_F(CraftVolumeTest, FailedCreateRollsBack) {
    for (std::string const flip : {"craft_create_volume_propose_error", "craft_create_volume_apply_error"}) {
        auto const info = craft_vol_info("craft_vol_rollback");
        auto const id = info.id;
        g_helper->set_flip_point(flip, 1);
        auto vol = create(clone(info));
        g_helper->remove_flip(flip);
        ASSERT_FALSE(vol) << flip;
        EXPECT_FALSE(hb()->get_volume(id)) << flip;

        // A retry while the rolled-back group waits for the reaper leaves it alone and reports the removal in progress.
        ASSERT_NE(group(id), nullptr) << flip;
        auto retry = create(clone(info));
        ASSERT_FALSE(retry) << flip;
        EXPECT_EQ(retry.error(), std::errc::operation_in_progress) << flip;

        ASSERT_TRUE(wait_for_group_gone(id)) << flip;
        ASSERT_TRUE(create(clone(info))) << flip;
    }
}

// A create whose local apply failed and whose rollback never ran (the receiver crashed first) leaves its group without
// a replica here. A retry neither proposes into that group nor destroys it, also when the group shows up only after
// the retry's own check (as a peer's join may install one), and after a restart: once the group is destroyed, the
// volume can be created again. Meanwhile the node reports the group among those without a replica here.
TEST_F(CraftVolumeTest, RetryLeavesAnUnfinishedGroupAlone) {
    auto const info = craft_vol_info("craft_vol_unfinished");
    auto const id = info.id;
    auto const without_replica = groups_without_replica();
    g_helper->set_flip_point("craft_create_volume_apply_error", 1);
    g_helper->set_flip_point("craft_create_volume_no_rollback", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_apply_error");
    g_helper->remove_flip("craft_create_volume_no_rollback");

    auto const expect_left_alone = [this, &info, &id, without_replica] {
        auto retry = create(clone(info));
        ASSERT_FALSE(retry);
        EXPECT_EQ(retry.error(), std::errc::operation_in_progress);
        EXPECT_FALSE(hb()->get_volume(id));
        auto const rd = group(id);
        ASSERT_NE(rd, nullptr);
        EXPECT_FALSE(is_going_away(*rd));
        EXPECT_EQ(groups_without_replica(), without_replica + 1);
    };
    expect_left_alone();

    // create_repl_dev hands the retry this group, which this node leads. Proposed into, its CreateVolume would fail
    // here, and the rollback would destroy the group.
    g_helper->set_flip_point("craft_create_volume_skip_group_check", 1);
    g_helper->set_flip_point("craft_create_volume_apply_error", 1);
    expect_left_alone();
    g_helper->remove_flip("craft_create_volume_skip_group_check");
    g_helper->remove_flip("craft_create_volume_apply_error");

    g_helper->restart();
    expect_left_alone();

    // Destroyed through its leader: this node, once its one-member group has elected it again after the restart.
    auto const leads = [&id] {
        auto const rd = group(id);
        return rd != nullptr && rd->is_leader();
    };
    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (!leads() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_TRUE(leads());
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::hs()->repl_service().remove_repl_dev(id)));
    EXPECT_EQ(groups_without_replica(), without_replica); // being destroyed, if not gone yet
    ASSERT_TRUE(wait_for_group_gone(id));
    auto vol = create(clone(info));
    ASSERT_TRUE(vol) << vol.error().message();
    EXPECT_NE((*vol)->craft_dev(), nullptr);
    EXPECT_EQ(groups_without_replica(), without_replica);
}

// A create that crashed between its index table and its superblock leaves the table behind. The table keeps its
// ordinal across restarts, so no other volume gets its chunks, and the volume's next create takes it over, also after
// one that failed with it. A create too large for the table fails instead.
TEST_F(CraftVolumeTest, LeftoverIndexTableIsTakenOver) {
    auto const info = craft_vol_info("craft_vol_leftover_index");
    auto const id = info.id;
    auto const table_ordinals = [] {
        std::set< uint32_t > ords;
        for (uint32_t o = 0; o < MAX_NUM_VOLUMES; ++o) {
            if (homestore::hs()->index_service().get_index_table(o)) { ords.insert(o); }
        }
        return ords;
    };
    auto const before = table_ordinals();

    g_helper->set_flip_point("craft_create_volume_crash_after_index", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_crash_after_index");
    g_helper->restart();

    // The table came back without its volume.
    std::vector< uint32_t > leftover;
    for (auto const o : table_ordinals()) {
        if (!before.contains(o)) { leftover.push_back(o); }
    }
    ASSERT_EQ(leftover.size(), 1u);
    auto const ordinal = leftover.front();
    ASSERT_FALSE(hb()->get_volume(id));

    // No other volume is given its ordinal.
    volume_id_t other_id;
    {
        auto other = create(craft_vol_info("craft_vol_leftover_other"));
        ASSERT_TRUE(other) << other.error().message();
        EXPECT_NE((*other)->ordinal(), ordinal);
        other_id = (*other)->id();
    }

    // A larger create of the volume fails rather than take over a table sized for a smaller one, and leaves it.
    ASSERT_TRUE(wait_for_group_gone(id));
    auto larger = clone(info);
    larger.size_bytes *= 2;
    ASSERT_FALSE(create(std::move(larger)));

    // A create of the volume that fails after taking the table over leaves it to the next one.
    ASSERT_TRUE(wait_for_group_gone(id));
    g_helper->set_flip_point("craft_create_volume_init_error", 1);
    ASSERT_FALSE(create(clone(info)));
    g_helper->remove_flip("craft_create_volume_init_error");
    ASSERT_TRUE(wait_for_group_gone(id));
    {
        auto vol = create(clone(info));
        ASSERT_TRUE(vol) << vol.error().message();
        EXPECT_EQ((*vol)->ordinal(), ordinal);
        EXPECT_EQ((*vol)->indx_table()->index_table()->ordinal(), ordinal);
    }

    g_helper->restart();
    auto vol = hb()->get_volume(id);
    ASSERT_TRUE(vol);
    EXPECT_EQ((*vol)->ordinal(), ordinal);
    EXPECT_NE((*vol)->craft_dev(), nullptr);
    EXPECT_TRUE(hb()->get_volume(other_id));
}
#endif

#ifdef _PRERELEASE
// ── An abrupt crash: ACrashReplaysWhatCommittedPastTheCheckpoint runs this binary twice more, as DISABLED_CrashBefore
// and then DISABLED_CrashAfter, on devices, a RAFT port and settings of their own (main()) ──

// The first child: a session and journal writes that a checkpoint covers, then RAFT entries committed past it: a Sync
// voiding a slot this member holds, a second login, a write, and a Sync that commits but never applies, so nothing here
// records it. Then it is killed, so no checkpoint at shutdown covers them.
TEST_F(CraftVolumeTest, DISABLED_CrashBefore) {
    if (SISL_OPTIONS["crash_phase"].as< uint32_t >() != 1) { GTEST_SKIP() << "the crash case's first child only"; }
    auto info = craft_vol_info("craft_vol_crash");
    auto const id = info.id;
    auto vol = create(std::move(info));
    ASSERT_TRUE(vol);
    auto* const dev = (*vol)->craft_dev();
    auto const login = propose_login(id, 42 /* client_token */, 7 /* term */);
    ASSERT_TRUE(login) << login.error().message();
    ASSERT_TRUE(wait_until([dev] { return dev->term() == 7; }));
    craft::client_hdr const hdr7{7 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    for (int64_t dlsn = 0; dlsn < 4; ++dlsn) {
        auto const w = write_slot(*vol, hdr7, dlsn);
        ASSERT_TRUE(w) << w.error().message();
    }
    ASSERT_TRUE(homeblocks::detail::sync_get(homestore::cp_mgr().trigger_cp_flush(true /* force */)));

    auto const voiding = propose_sync(id, 3 /* rs_commit_lsn */, 42 /* client_token */, 7 /* term */, {2});
    ASSERT_TRUE(voiding) << voiding.error().message();
    ASSERT_TRUE(wait_until([dev] { return dev->commit_lsn() == 3; }));
    auto const relogin = propose_login(id, 44 /* client_token */, 9 /* term */);
    ASSERT_TRUE(relogin) << relogin.error().message();
    ASSERT_TRUE(wait_until([dev] { return dev->term() == 9; }));
    craft::client_hdr const hdr9{9 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    auto const w = write_slot(*vol, hdr9, 4);
    ASSERT_TRUE(w) << w.error().message();
    // Applied, the last Sync could be recorded as applied before the kill, and the restart would rightly skip it. Its
    // proposal waits for the apply: a thread of its own makes it, which the kill ends. Committed, it raised the
    // watermark.
    dev->pause_apply();
    std::thread([id] {
        (void)propose_sync(id, 4 /* rs_commit_lsn */, 44 /* client_token */, 9 /* term */, {});
    }).detach();
    ASSERT_TRUE(wait_until([dev] { return dev->durable_state().sync_watermark == 4; }));
    std::raise(SIGKILL);
}

// The second child, restarted on the first one's devices with its journal's reattach held (main()): HomeStore's RAFT
// log replay hands the volume the entries committed past the checkpoint, held until the device has recovered. The
// device comes back with the session and the verdict, persisted before they took effect, skips the entries whose effect
// it holds, and applies the last Sync, which only the replay brought back.
TEST_F(CraftVolumeTest, DISABLED_CrashAfter) {
    if (SISL_OPTIONS["crash_phase"].as< uint32_t >() != 2) { GTEST_SKIP() << "the crash case's second child only"; }
    auto const ids = hb()->volume_ids();
    ASSERT_EQ(ids.size(), 1u);
    auto vol = hb()->get_volume(ids[0]);
    ASSERT_TRUE(vol);
    auto* const dev = (*vol)->craft_dev();
    ASSERT_NE(dev, nullptr);
    EXPECT_FALSE(dev->is_faulted());
    EXPECT_EQ(dev->term(), 9u);
    EXPECT_EQ(dev->client_token(), 44u);
    EXPECT_TRUE(wait_until([dev] { return dev->commit_lsn() == 4; })) << "commit_lsn " << dev->commit_lsn();

    craft::client_hdr const hdr{9 /* term */, -1 /* commit_lsn */, -1 /* all_committed_lsn */};
    auto const late = write_slot(*vol, hdr, 2);
    ASSERT_FALSE(late) << "a write to the slot voided before the crash";
    EXPECT_EQ(late.error(), make_error_condition(volume_error::EMPTY_SLOT));
    for (int64_t dlsn : {0, 1, 3, 4}) {
        EXPECT_TRUE(reads_back(*vol, hdr, 4 /* read_lsn */, dlsn)) << "slot " << dlsn;
    }
    // Every slot's blocks are the allocator's: slot 4's, written past the checkpoint, because the recovery committed
    // them again, and slot 2's, because nothing freed them twice: the free its verdict made before the crash, the crash
    // undid (its blocks leak), and the replayed Sync isn't applied again.
    for (int64_t dlsn = 0; dlsn <= 4; ++dlsn) {
        auto const slot = homeblocks::detail::sync_get(dev->journal_slot_for_test(dlsn));
        ASSERT_TRUE(slot) << "slot " << dlsn << ": " << slot.error().message();
        auto pieces = slot->blkid.iterate();
        while (auto const piece = pieces.next()) {
            EXPECT_TRUE(homestore::data_service().is_blk_alloced(*piece)) << "slot " << dlsn;
        }
    }
}

// Runs this binary as the crash case's child `phase` and returns its wait status.
static int run_crash_child(uint32_t phase) {
    std::vector< std::string > args{
        "/proc/self/exe", fmt::format("--crash_phase={}", phase),
        fmt::format("--gtest_filter=CraftVolumeTest.DISABLED_Crash{}", phase == 1 ? "Before" : "After"),
        "--gtest_also_run_disabled_tests",
        fmt::format("--repl_port={}", SISL_OPTIONS["crash_repl_port"].as< uint16_t >()),
        fmt::format("--index_chunk_size_mb={}", SISL_OPTIONS["index_chunk_size_mb"].as< uint32_t >()),
        fmt::format("--data_chunk_size_mb={}", SISL_OPTIONS["data_chunk_size_mb"].as< uint32_t >()),
        "--config_path=craft_volume_crash_cfg",
        // Only the test's own checkpoint: what commits after it, a timer's can't cover.
        "--override_config", "homestore_config.generic.cp_timer_us:3600000000"};
    std::vector< char* > argv;
    for (auto& a : args) {
        argv.push_back(a.data());
    }
    argv.push_back(nullptr);
    pid_t pid;
    if (posix_spawn(&pid, argv[0], nullptr, nullptr, argv.data(), environ) != 0) { return -1; }
    int status = 0;
    if (waitpid(pid, &status, 0) != pid) { return -1; }
    return status;
}

// An abrupt crash with RAFT entries committed past the last checkpoint: the replay of the RAFT log brings them back,
// into the volume's hold while its journal's reattach is held, and the device recovers with every effect once.
TEST_F(CraftVolumeTest, ACrashReplaysWhatCommittedPastTheCheckpoint) {
    auto const crashed = run_crash_child(1);
    ASSERT_TRUE(crashed != -1 && WIFSIGNALED(crashed) && WTERMSIG(crashed) == SIGKILL) << "wait status " << crashed;
    auto const recovered = run_crash_child(2);
    EXPECT_TRUE(recovered != -1 && WIFEXITED(recovered) && WEXITSTATUS(recovered) == 0) << "wait status " << recovered;
}
#endif

// ── exposures ────────────────────────────────────────────────────────────────

class CraftExposureTest : public CraftVolumeTest {
public:
    exposure_client const client_a{.name = "10.9.8.7", .addr = "10.9.8.7"};
    exposure_client const client_b{.name = "10.9.8.6", .addr = "10.9.8.6"};
    std::shared_ptr< test_common::FakeExposureHandler > handler =
        std::make_shared< test_common::FakeExposureHandler >();

    void TearDown() override { hb()->set_craft_handler(nullptr); }

    volume_id_t create_exposable(std::string const& base) {
        auto info = craft_vol_info(base);
        auto const id = info.id;
        EXPECT_TRUE(create(std::move(info)));
        return id;
    }
    result< exposure_state > expose(volume_id_t const& id, exposure_client const& c) {
        return homeblocks::detail::sync_get(hb()->expose_volume(id, c));
    }
    status conceal(volume_id_t const& id, std::string const& name) {
        return homeblocks::detail::sync_get(hb()->conceal_volume(id, name));
    }
    // Waits for this member's endpoint to be in the partition's exposure, and returns it.
    std::optional< exposure_endpoint > wait_for_own_endpoint(
        volume_id_t const& id,
        std::function< bool(exposure_endpoint const&) > pred = [](auto const&) { return true; }) {
        std::optional< exposure_endpoint > found;
        wait_until([&] {
            auto const s = hb()->get_exposure(id);
            if (!s) { return false; }
            auto const it = s->endpoints.find(g_helper->svc_id());
            if (it == s->endpoints.end() || !pred(it->second)) { return false; }
            found = it->second;
            return true;
        });
        return found;
    }
};

TEST_F(CraftExposureTest, AnExposeReturnsOnceAppliedAndThisMemberPublishesItsEndpoint) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose");
    EXPECT_EQ(hb()->get_exposure(id), exposure_state{});

    auto const s = expose(id, client_a);
    ASSERT_TRUE(s) << s.error().message();
    EXPECT_TRUE(s->exposed());
    EXPECT_EQ(s->client, client_a);

    auto const ep = wait_for_own_endpoint(id);
    ASSERT_TRUE(ep);
    EXPECT_EQ(ep->host, "10.0.0.1");
    EXPECT_EQ(ep->port, 4420);
    EXPECT_EQ(ep->username, "user-1");
    EXPECT_EQ(ep->password, "secret-1");
    EXPECT_EQ(handler->changes(id).back(), *hb()->get_exposure(id));

    auto const again = expose(id, client_a);
    ASSERT_TRUE(again);
    EXPECT_EQ(again->epoch, s->epoch);
    EXPECT_EQ(again->endpoints.at(g_helper->svc_id()), *ep);
    EXPECT_EQ(handler->mints(), 1);
    remove(id);
}

TEST_F(CraftExposureTest, AnotherClientTakesOverWithAFreshCredential) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose_handover");
    auto const first = expose(id, client_a);
    ASSERT_TRUE(first);
    ASSERT_TRUE(wait_for_own_endpoint(id));

    auto const second = expose(id, client_b);
    ASSERT_TRUE(second) << second.error().message();
    EXPECT_GT(second->epoch, first->epoch);
    EXPECT_EQ(second->client, client_b);
    auto const ep = wait_for_own_endpoint(id, [](auto const& e) { return e.username == "user-2"; });
    ASSERT_TRUE(ep);
    EXPECT_EQ(hb()->get_exposure(id)->epoch, second->epoch);
    auto const changes = handler->changes(id);
    EXPECT_TRUE(std::ranges::any_of(changes, [&](auto const& c) {
        return c.client == client_b && c.endpoints.empty();
    })) << "the handler heard of the takeover before the new endpoint";
    remove(id);
}

TEST_F(CraftExposureTest, AConcealClearsTheExposureOfItsClientOrOfAny) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_conceal");
    ASSERT_TRUE(expose(id, client_a));
    ASSERT_TRUE(wait_for_own_endpoint(id));

    auto const other = conceal(id, client_b.name);
    ASSERT_FALSE(other);
    EXPECT_EQ(other.error(), std::errc::device_or_resource_busy);
    EXPECT_TRUE(hb()->get_exposure(id)->exposed());
    ASSERT_TRUE(conceal(id, client_a.name));
    EXPECT_EQ(hb()->get_exposure(id), exposure_state{});
    EXPECT_EQ(handler->changes(id).back(), exposure_state{});

    ASSERT_TRUE(expose(id, client_b));
    ASSERT_TRUE(conceal(id, ""));
    EXPECT_EQ(hb()->get_exposure(id), exposure_state{});
    ASSERT_TRUE(conceal(id, ""));
    remove(id);
}

TEST_F(CraftExposureTest, RemovingAnExposedPartitionClearsItsExposure) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose_removed");
    ASSERT_TRUE(expose(id, client_a));
    ASSERT_TRUE(wait_for_own_endpoint(id));
    remove(id);
    EXPECT_TRUE(wait_until([&] {
        auto const changes = handler->changes(id);
        return !changes.empty() && changes.back() == exposure_state{};
    }));
}

TEST_F(CraftExposureTest, NothingIsPublishedUntilTheReplicaCanServe) {
    handler->set_address(std::nullopt);
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose_not_ready");
    ASSERT_TRUE(expose(id, client_a));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    EXPECT_TRUE(hb()->get_exposure(id)->endpoints.empty());
    EXPECT_EQ(handler->mints(), 0);

    handler->set_address(std::pair{std::string{"10.0.0.2"}, uint16_t{4421}});
    hb()->reconcile_exposure(id);
    auto const ep = wait_for_own_endpoint(id);
    ASSERT_TRUE(ep);
    EXPECT_EQ(ep->host, "10.0.0.2");
    remove(id);
}

TEST_F(CraftExposureTest, AMovedAddressIsPublishedWithTheSameCredential) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose_moved");
    ASSERT_TRUE(expose(id, client_a));
    auto const before = wait_for_own_endpoint(id);
    ASSERT_TRUE(before);

    handler->set_address(std::pair{std::string{"10.0.0.3"}, uint16_t{4422}});
    hb()->reconcile_exposure(id);
    auto const after = wait_for_own_endpoint(id, [](auto const& e) { return e.host == "10.0.0.3"; });
    ASSERT_TRUE(after);
    EXPECT_EQ(after->port, 4422);
    EXPECT_EQ(after->username, before->username);
    EXPECT_EQ(after->password, before->password);
    EXPECT_EQ(handler->mints(), 1);
    remove(id);
}

// The exposure comes back from its record and the log, without the handler: setting it reports the exposure once, and
// nothing new is proposed, the endpoint being in it already.
TEST_F(CraftExposureTest, AnExposureSurvivesARestartAndIsReportedOnceTheHandlerIsSet) {
    hb()->set_craft_handler(handler);
    auto const id = create_exposable("craft_expose_restart");
    ASSERT_TRUE(expose(id, client_a));
    ASSERT_TRUE(wait_for_own_endpoint(id));
    auto const before = hb()->get_exposure(id);

    for (int i = 0; i < 2; ++i) {
        g_helper->restart();
        ASSERT_TRUE(wait_until([&] { return hb()->get_exposure(id).has_value(); })) << "restart " << i;
        EXPECT_EQ(hb()->get_exposure(id), before) << "restart " << i;

        auto const restarted = std::make_shared< test_common::FakeExposureHandler >();
        hb()->set_craft_handler(restarted);
        EXPECT_EQ(restarted->changes(id), std::vector< exposure_state >{*before}) << "restart " << i;
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        EXPECT_EQ(hb()->get_exposure(id), before) << "restart " << i;
        EXPECT_EQ(restarted->mints(), 0) << "restart " << i;
    }
    remove(id);
}

TEST_F(CraftExposureTest, InvalidRequestsAreRefused) {
    auto const unknown = craft_volume_id("craft_expose_no_such_volume");
    EXPECT_FALSE(hb()->get_exposure(unknown));
    auto const r = expose(unknown, client_a);
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), volume_error::UNKNOWN_VOLUME);
    EXPECT_FALSE(conceal(unknown, ""));

    auto const id = create_exposable("craft_expose_invalid");
    auto const no_name = expose(id, exposure_client{.name = "", .addr = "10.9.8.7"});
    ASSERT_FALSE(no_name);
    EXPECT_EQ(no_name.error(), std::errc::invalid_argument);
    auto const too_long = expose(id, exposure_client{.name = std::string(UINT16_MAX + 1, 'x'), .addr = ""});
    ASSERT_FALSE(too_long);
    EXPECT_EQ(too_long.error(), std::errc::invalid_argument);
    EXPECT_EQ(hb()->get_exposure(id), exposure_state{});
    remove(id);
}

int main(int argc, char* argv[]) {
    int parsed_argc = argc;
    char** orig_argv = argv;

    std::vector< std::string > args;
    for (int i = 0; i < argc; ++i) {
        args.emplace_back(argv[i]);
    }

    ::testing::InitGoogleTest(&parsed_argc, argv);
    SISL_OPTIONS_LOAD(parsed_argc, argv, logging, test_common_setup, test_craft_volume_setup, config);
    spdlog::set_pattern("[%D %T%z] [%^%l%$] [%n] [%t] %v");
    // The settings files (with any --override_config) are written there when HomeStore registers its settings.
    if (SISL_OPTIONS.count("config_path")) {
        std::filesystem::create_directories(SISL_OPTIONS["config_path"].as< std::string >());
    }

    // A child of the crash case runs on devices of its own: the first one formats them, the second restarts on them.
    auto const crash_phase = SISL_OPTIONS["crash_phase"].as< uint32_t >();
    g_helper = std::make_unique< test_common::HBTestHelper >(
        crash_phase ? "test_craft_volume_crash" : "test_craft_volume", args, orig_argv);
    auto const port = SISL_OPTIONS["repl_port"].as< uint16_t >();
    g_helper->set_config_hook([port](home_blocks_config& cfg) {
        cfg.repl_mode = replication_mode::CRAFT;
        cfg.repl_svc_port = port;
        // A single node: every group has this node as its only member.
        cfg.lookup_peer = [port](peer_id_t const&) { return std::pair< std::string, uint16_t >{"127.0.0.1", port}; };
    });
#ifdef _PRERELEASE
    // After the crash, the journal's reattach is held: the RAFT log replay hands its entries to the volume's hold.
    if (crash_phase == 2) { g_helper->set_retval_flip("craft_reattach_delay_ms", 5000 /* ms */, 1000); }
#endif
    g_helper->setup(crash_phase != 2 /* format */);
    auto ret = RUN_ALL_TESTS();
    g_helper->teardown();

    return ret;
}
