#include <array>
#include <string>
#include <latch>
#include <gtest/gtest.h>
#include <sisl/flip/flip_client.hpp>
#include <iomgr/iomgr_flip.hpp>
#include <sisl/options/options.h>
#include "hb_internal.hpp"
#include <volume/volume.hpp>
#include <volume/volume_chunk_selector.hpp>
#include "test_common.hpp"

#include <future>
#include <thread>
#include <atomic>
#include <algorithm>
#include <unordered_set>

SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)
SISL_OPTION_GROUP(test_volume_chunk_selector,
                  (num_vols, "", "num_vols", "number of volumes", ::cxxopts::value< uint32_t >()->default_value("2"),
                   "number"));

SISL_OPTIONS_ENABLE(logging, test_common_setup, test_volume_chunk_selector)
SISL_LOGGING_DECL(test_volume_chunk_selector)

using namespace homeblocks;

namespace homestore {
// This part take from HomeObject test code.
// This is a fake implementation of Chunk/VChunk to avoid linking with homestore instance.
// if redefinition error was seen while building this file, any api being added in homestore::Chunk/VChunk, also needs
// to add one here to avoid redefinition error.
// Compiler will get confused if symbol can't be resolved locally(e.g. in this file), and will try to find it in
// homestore library which will cause redefine error.
class Chunk : public std::enable_shared_from_this< Chunk > {
public:
    uint32_t available_blks() const { return m_available_blks; }

    void set_available_blks(uint32_t available_blks) { m_available_blks = available_blks; }

    uint32_t get_defrag_nblks() const { return m_defrag_nblks; }

    void set_defrag_nblks(uint32_t defrag_nblks) { m_defrag_nblks = defrag_nblks; }

    uint32_t get_pdev_id() const { return m_pdev_id; }

    void set_pdev_id(uint32_t pdev_id) { m_pdev_id = pdev_id; }

    uint16_t get_chunk_id() const { return m_chunk_id; }

    blk_num_t get_total_blks() const { return m_total_blks; }
    void set_chunk_id(uint16_t chunk_id) { m_chunk_id = chunk_id; }
    uint64_t size() const { return 16 * Ki; }

    Chunk(uint32_t pdev_id, uint16_t chunk_id, uint32_t available_blks = 0, uint32_t defrag_nblks = 0) {
        m_available_blks = available_blks == 0 ? size() / 4096 : available_blks;
        m_total_blks = m_available_blks;
        m_pdev_id = pdev_id;
        m_chunk_id = chunk_id;
        m_defrag_nblks = defrag_nblks;
    }

    uint32_t m_available_blks;
    uint32_t m_total_blks;
    uint32_t m_pdev_id;
    uint16_t m_chunk_id;
    uint32_t m_defrag_nblks;
};

VChunk::VChunk(cshared< Chunk >& chunk) : m_internal_chunk(chunk) {}

void VChunk::set_user_private(const sisl::blob& data) {}

const uint8_t* VChunk::get_user_private() const { return nullptr; };

blk_num_t VChunk::available_blks() const { return m_internal_chunk->available_blks(); }

blk_num_t VChunk::get_defrag_nblks() const { return m_internal_chunk->get_defrag_nblks(); }

uint32_t VChunk::get_pdev_id() const { return m_internal_chunk->get_pdev_id(); }

uint16_t VChunk::get_chunk_id() const { return m_internal_chunk->get_chunk_id(); }

blk_num_t VChunk::get_total_blks() const { return m_internal_chunk->get_total_blks(); }

blk_num_t VChunk::get_used_blks() const { return get_total_blks() - available_blks(); }

uint64_t VChunk::size() const { return m_internal_chunk->size(); }

// Stand-in for the blk allocator reset: the chunk is empty again
void VChunk::reset() { m_internal_chunk->set_available_blks(m_internal_chunk->get_total_blks()); }

cshared< Chunk > VChunk::get_internal_chunk() const { return m_internal_chunk; }

// void VChunk::reset_block_allocator() {}

} // namespace homestore

template < typename Pred >
void wait_until(Pred&& pred, std::chrono::milliseconds timeout = std::chrono::milliseconds{5000},
                std::chrono::milliseconds poll = std::chrono::milliseconds{50}) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!pred() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(poll);
    }
    ASSERT_TRUE(pred());
}

class ChunkSelectorTest : public ::testing::Test {
public:
    ChunkSelectorTest() {}
    void SetUp() override {}

    void TearDown() override {}

    auto add_chunks_per_pdev(shared< VolumeChunkSelector > chunk_sel, uint32_t pdevs, uint32_t num_chunks_per_pdev) {
        std::vector< shared< homestore::Chunk > > chunks;
        for (uint32_t i = 0, chunk_id = 0; i < pdevs; i++) {
            for (uint32_t j = 0; j < num_chunks_per_pdev; j++) {
                auto chunk = std::make_shared< homestore::Chunk >(i /*pdev*/, chunk_id++);
                chunk_sel->add_chunk(chunk);
                chunks.emplace_back(chunk);
            }
        }
        return chunks;
    }

#ifdef _PRERELEASE
    void set_flip_point(const std::string flip_name) {
        flip::FlipCondition null_cond;
        flip::FlipFrequency freq;
        freq.set_count(2);
        freq.set_percent(100);
        m_fc.inject_noreturn_flip(flip_name, std::array< flip::FlipCondition, 1 >{null_cond}, freq);
        LOGI("Flip {} set", flip_name);
    }

    void remove_flip(const std::string flip_name) {
        m_fc.remove_flip(flip_name);
        LOGI("Flip {} removed", flip_name);
    }
#endif

private:
#ifdef _PRERELEASE
    flip::FlipClient m_fc{iomgr_flip::instance()};
#endif
};

TEST_F(ChunkSelectorTest, AllocateReleaseChunksTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    uint32_t pdevs = 3, num_chunks_per_pdev = 20, pdev_id;
    // Add chunks to chunk selector, each chunk is 16KB, so 3 * 20 * 16KB = 960KB
    add_chunks_per_pdev(chunk_sel, pdevs, num_chunks_per_pdev);
    auto init_num_free_chunks = chunk_sel->num_free_chunks();

    // Allocate chunks for multiple volumes to simulate volume create.
    auto vol1_chunks = chunk_sel->allocate_init_chunks(0 /* ordinal */, 180 * Ki, pdev_id);
    RELEASE_ASSERT(!vol1_chunks.empty(), "no chunks");

    // Since we lazily allocate chunks, we can allocate more than sum
    // of all volume sizes. Make sure same chunks not allocated to multiple volumes.
    for (uint32_t i = 1; i < 5; i++) {
        auto vol_chunks = chunk_sel->allocate_init_chunks(i /* ordinal */, 180 * Ki, pdev_id);
        RELEASE_ASSERT(!vol_chunks.empty(), "no chunks");
        bool noDuplicates = std::none_of(vol1_chunks.begin(), vol1_chunks.end(), [&](int elem) {
            return std::unordered_set< int >(vol_chunks.begin(), vol_chunks.end()).count(elem) > 0;
        });
        RELEASE_ASSERT(noDuplicates, "Duplicate chunks allocated across volumes");
    }

    // Release all chunks to simulate volume destroy.
    for (uint32_t i = 0; i < 5; i++) {
        chunk_sel->release_chunks(i /* ordinal */);
    }

    wait_until([&] { return chunk_sel->num_free_chunks() == init_num_free_chunks; }, std::chrono::seconds{10},
               std::chrono::milliseconds{100});

    // All the chunks will be free.
    RELEASE_ASSERT_EQ(init_num_free_chunks, chunk_sel->num_free_chunks(), "num free chunks mismatch");
}

// room_for() asks what allocate_init_chunks() needs: all of a volume's chunks free on one device.
TEST_F(ChunkSelectorTest, RoomForTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [](uint64_t, const std::vector< chunk_num_t >&) {});
    EXPECT_EQ(chunk_sel->room_for(16 * Ki).most_free, 0u) << "no chunks yet";
    add_chunks_per_pdev(chunk_sel, /*pdevs=*/2, /*num_chunks_per_pdev=*/3); // 16 KiB chunks
    auto const r = chunk_sel->room_for(40 * Ki);
    EXPECT_EQ(r.needed, 3u);
    EXPECT_EQ(r.most_free, 3u);

    uint32_t pdev_id;
    ASSERT_FALSE(chunk_sel->allocate_init_chunks(0, 40 * Ki, pdev_id).empty());
    EXPECT_EQ(chunk_sel->room_for(40 * Ki).most_free, 3u) << "the other device";
    ASSERT_FALSE(chunk_sel->allocate_init_chunks(1, 40 * Ki, pdev_id).empty());
    EXPECT_EQ(chunk_sel->room_for(40 * Ki).most_free, 2u);
    EXPECT_TRUE(chunk_sel->allocate_init_chunks(2, 40 * Ki, pdev_id).empty()) << "room_for() said it wouldn't fit";
}

TEST_F(ChunkSelectorTest, SelectChunksTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});
    uint32_t pdevs = 3, num_chunks_per_pdev = 20, pdev_id;
    // Add chunks to chunk selector, each chunk is 16KB, so 3 * 20 * 16KB = 960KB
    add_chunks_per_pdev(chunk_sel, pdevs, num_chunks_per_pdev);

    // Create volume, get its active chunk list, do select_chunk multiple times.
    // Make sure every time chunk is selected in round robin fashion from the active ones.
    auto vol1_chunks = chunk_sel->allocate_init_chunks(0 /* ordinal */, 180 * Ki, pdev_id);
    RELEASE_ASSERT(!vol1_chunks.empty(), "no chunks");

    // Get the active chunks and make sure its round robin in selection.
    auto active_chunks = chunk_sel->get_chunks(0);
    std::vector< homestore::chunk_num_t > active_chunk_ids;
    for (auto& chunk : active_chunks) {
        active_chunk_ids.emplace_back(chunk->get_chunk_id());
    }
    for (int i = 0; i < 20; i++) {
        homestore::blk_alloc_hints hints;
        hints.application_hint = 0;
        auto chunk = chunk_sel->select_chunk(1 /* nblks */, hints);
        RELEASE_ASSERT(chunk, "Chunk not available");
        RELEASE_ASSERT_EQ(chunk->get_chunk_id(), active_chunk_ids[i % active_chunk_ids.size()], "invalid chunk");
    }
}

#ifdef _PRERELEASE
TEST_F(ChunkSelectorTest, ResizeNumChunksTest) {
    auto latch = std::make_shared< std::latch >(1);
    auto chunk_sel = std::make_shared< VolumeChunkSelector >(
        "test", [latch, this](uint64_t vol_ord, const std::vector< chunk_num_t >& chunk_ids) {
            RELEASE_ASSERT(!chunk_ids.empty(), "Empty chunk ids");
            latch->count_down();
        });

    // Set the flip point to trigger resize op.
    set_flip_point("vol_num_chunks_force_resize_op");

    // Add chunks to chunk selector, each chunk is 16KB, so 3 * 20 * 16KB = 960KB
    uint32_t pdevs = 3, num_chunks_per_pdev = 20, pdev_id;
    add_chunks_per_pdev(chunk_sel, pdevs, num_chunks_per_pdev);

    auto initial_chunk_ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 180 * Ki, pdev_id);
    RELEASE_ASSERT(!initial_chunk_ids.empty(), "no chunks");
    auto initial_chunks = chunk_sel->get_chunks(0);

    // This will trigger resize op where additional chunks are created.
    // We wait till we get the callback notification with new chunk id's
    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;
    auto chunk = chunk_sel->select_chunk(1 /* nblks */, hints);
    RELEASE_ASSERT(chunk, "Chunk not available");
    latch->wait();

    auto resized_chunks = chunk_sel->get_chunks(0);
    RELEASE_ASSERT_GT(resized_chunks.size(), initial_chunks.size(), "Resize op failed");

    // The flip's remaining count would force a resize in a later test, whose worker outlives that test's selector
    remove_flip("vol_num_chunks_force_resize_op");
}
#endif

TEST_F(ChunkSelectorTest, RecoverChunksTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});
    uint32_t pdevs = 3, num_chunks_per_pdev = 20;
    // Add chunks to chunk selector, each chunk is 16KB, so 3 * 20 * 16KB = 960KB
    add_chunks_per_pdev(chunk_sel, pdevs, num_chunks_per_pdev);

    std::vector< homestore::chunk_num_t > chunk_ids;
    for (uint32_t i = 0; i < 10; i++) {
        chunk_ids.push_back(i);
    }

    // Simulate a recovery.
    chunk_sel->recover_chunks(0 /* ordinal*/, 0 /*pdev */, 180 * Ki, chunk_ids);
    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;
    auto chunk = chunk_sel->select_chunk(1 /* nblks */, hints);
    RELEASE_ASSERT(chunk, "Chunk not available");
}

TEST_F(ChunkSelectorTest, ConcurrentAllocateSameVolumeTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    add_chunks_per_pdev(chunk_sel, 2 /*pdevs*/, 10 /*chunks per pdev*/);

    std::vector< chunk_num_t > r1, r2;
    uint32_t pdev1{UINT32_MAX}, pdev2{UINT32_MAX};
    std::atomic< bool > go{false};

    auto worker = [&](std::vector< chunk_num_t >& out, uint32_t& pdev) {
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        out = chunk_sel->allocate_init_chunks(0 /* same volume */, 64 * Ki, pdev);
    };

    std::thread t1(worker, std::ref(r1), std::ref(pdev1));
    std::thread t2(worker, std::ref(r2), std::ref(pdev2));

    go.store(true, std::memory_order_release);
    t1.join();
    t2.join();

    ASSERT_FALSE(r1.empty());
    ASSERT_FALSE(r2.empty());

    std::sort(r1.begin(), r1.end());
    std::sort(r2.begin(), r2.end());

    EXPECT_EQ(r1, r2);
    EXPECT_EQ(pdev1, pdev2);

    auto chunks = chunk_sel->get_chunks(0);
    ASSERT_EQ(chunks.size(), r1.size());

    std::unordered_set< chunk_num_t > uniq{r1.begin(), r1.end()};
    EXPECT_EQ(uniq.size(), r1.size());
}

TEST_F(ChunkSelectorTest, SelectChunkReturnsNullWhenOutOfSpaceTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    // Single chunk volume, but no space in the chunk
    auto chunk = std::make_shared< homestore::Chunk >(0 /*pdev*/, 0 /*chunk_id*/);
    chunk->set_available_blks(0);
    chunk_sel->add_chunk(chunk);

    uint32_t pdev_id{UINT32_MAX};
    auto ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 8 * Ki /* <= one chunk */, pdev_id, false);
    ASSERT_FALSE(ids.empty());

    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;

    auto start = std::chrono::steady_clock::now();
    auto out = chunk_sel->select_chunk(1 /* nblks */, hints);
    auto dur = std::chrono::steady_clock::now() - start;

    EXPECT_EQ(out, nullptr);
    EXPECT_LT(dur, std::chrono::seconds(2));
}

TEST_F(ChunkSelectorTest, ConcurrentSelectAndReleaseTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    add_chunks_per_pdev(chunk_sel, 2 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free_before_alloc = chunk_sel->num_free_chunks();

    uint32_t pdev_id{UINT32_MAX};
    auto ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 64 * Ki, pdev_id);
    ASSERT_FALSE(ids.empty());

    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;

    std::atomic< bool > done{false};
    std::atomic< uint32_t > select_success{0};
    std::atomic< uint32_t > select_null{0};

    std::thread selector([&] {
        while (!done.load(std::memory_order_acquire)) {
            auto chunk = chunk_sel->select_chunk(1 /* nblks */, hints);
            if (chunk) {
                ++select_success;
            } else {
                ++select_null;
                break;
            }
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    std::thread releaser([&] {
        chunk_sel->release_chunks(0 /* ordinal */);
        done.store(true, std::memory_order_release);
    });

    releaser.join();
    selector.join();

    wait_until([&] { return chunk_sel->num_free_chunks() == total_free_before_alloc; },
               std::chrono::milliseconds{10000});

    EXPECT_EQ(chunk_sel->num_free_chunks(), total_free_before_alloc);
    EXPECT_TRUE(chunk_sel->get_chunks(0).empty());
    EXPECT_GT(select_success.load() + select_null.load(), 0u);
}

TEST_F(ChunkSelectorTest, ResizeCallbackBlockedThenReleaseTest) {
    std::promise< void > cb_entered_promise;
    auto cb_entered = cb_entered_promise.get_future();

    std::promise< void > allow_cb_exit_promise;
    auto allow_cb_exit = allow_cb_exit_promise.get_future();

    auto chunk_sel = std::make_shared< VolumeChunkSelector >(
        "test", [&, this](uint64_t, const std::vector< chunk_num_t >& chunk_ids) {
            EXPECT_FALSE(chunk_ids.empty());
            cb_entered_promise.set_value();
            allow_cb_exit.wait();
        });

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free_before_alloc = chunk_sel->num_free_chunks();

    uint32_t pdev_id{UINT32_MAX};
    auto ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 64 * Ki /* max_num_chunks > 1 */, pdev_id, true);
    ASSERT_FALSE(ids.empty());

    // Exhaust currently active chunks so select_chunk() must try resize
    auto active_chunks = chunk_sel->get_chunks(0);
    ASSERT_FALSE(active_chunks.empty());
    for (auto& c : active_chunks) {
        c->get_internal_chunk()->set_available_blks(0);
    }

    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;

    std::thread selector([&] { (void)chunk_sel->select_chunk(1 /* nblks */, hints); });

    ASSERT_EQ(cb_entered.wait_for(std::chrono::seconds(2)), std::future_status::ready);

    std::thread releaser([&] { chunk_sel->release_chunks(0 /* ordinal */); });

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    allow_cb_exit_promise.set_value();

    selector.join();
    releaser.join();

    wait_until([&] { return chunk_sel->num_free_chunks() == total_free_before_alloc; },
               std::chrono::milliseconds{10000});

    EXPECT_EQ(chunk_sel->num_free_chunks(), total_free_before_alloc);
    EXPECT_TRUE(chunk_sel->get_chunks(0).empty());
}

TEST_F(ChunkSelectorTest, RecoverReleaseReallocateTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free = chunk_sel->num_free_chunks();

    std::vector< homestore::chunk_num_t > recovered_ids{0, 1, 2};
    ASSERT_TRUE(chunk_sel->recover_chunks(0 /* ordinal */, 0 /* pdev */, 48 * Ki, recovered_ids));

    auto recovered_chunks = chunk_sel->get_chunks(0);
    ASSERT_EQ(recovered_chunks.size(), recovered_ids.size());

    chunk_sel->release_chunks(0 /* ordinal */);

    wait_until([&] { return chunk_sel->num_free_chunks() == total_free; }, std::chrono::milliseconds{10000});

    uint32_t pdev_id{UINT32_MAX};
    auto new_ids = chunk_sel->allocate_init_chunks(1 /* new ordinal */, 48 * Ki, pdev_id, true);
    ASSERT_FALSE(new_ids.empty());
    EXPECT_EQ(pdev_id, 0u);
}

TEST_F(ChunkSelectorTest, ResizeClampsToFreePoolTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    // One pdev with 4 chunks of 16KB. vol0 may grow to 4 chunks and vol1 to 3, so the pool is overcommitted and a
    // resize can ask for more chunks than are left
    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 4 /*chunks per pdev*/);

    uint32_t pdev_id{UINT32_MAX};
    ASSERT_EQ(chunk_sel->allocate_init_chunks(0 /* ordinal */, 64 * Ki, pdev_id).size(), 1u);
    ASSERT_EQ(chunk_sel->allocate_init_chunks(1 /* ordinal */, 48 * Ki, pdev_id).size(), 1u);
    ASSERT_EQ(chunk_sel->num_free_chunks(), 2u);

    homestore::blk_alloc_hints hints;

    // vol0 wants 3 more chunks but only 2 are left; it must get those 2 instead of asserting
    for (auto& c : chunk_sel->get_chunks(0)) {
        c->get_internal_chunk()->set_available_blks(0);
    }
    hints.application_hint = 0;
    EXPECT_NE(chunk_sel->select_chunk(1 /* nblks */, hints), nullptr);
    EXPECT_EQ(chunk_sel->get_chunks(0).size(), 3u);
    EXPECT_EQ(chunk_sel->num_free_chunks(), 0u);

    // vol1 is full and the pool is empty, so it is out of space.
    for (auto& c : chunk_sel->get_chunks(1)) {
        c->get_internal_chunk()->set_available_blks(0);
    }
    hints.application_hint = 1;
    auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(chunk_sel->select_chunk(1 /* nblks */, hints), nullptr);
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
}

TEST_F(ChunkSelectorTest, ResizeAheadOfDemandTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);

    uint32_t pdev_id{UINT32_MAX};
    ASSERT_EQ(chunk_sel->allocate_init_chunks(0 /* ordinal */, 64 * Ki, pdev_id).size(), 1u);

    // The only active chunk is less than half free but not full: select_chunk() must return it right away and grow
    // the volume in the background
    auto active = chunk_sel->get_chunks(0);
    active[0]->get_internal_chunk()->set_available_blks(1);

    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;
    EXPECT_EQ(chunk_sel->select_chunk(1 /* nblks */, hints), active[0]->get_internal_chunk());

    wait_until([&] { return chunk_sel->get_chunks(0).size() > 1; });
}

TEST_F(ChunkSelectorTest, QuiesceWaitsForRunningResizeTest) {
    std::promise< void > cb_entered_promise;
    auto cb_entered = cb_entered_promise.get_future();
    std::promise< void > allow_cb_exit_promise;
    auto allow_cb_exit = allow_cb_exit_promise.get_future();
    std::atomic< uint32_t > num_cb{0};

    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [&, this](uint64_t, const std::vector< chunk_num_t >&) {
            if (num_cb++ == 0) { cb_entered_promise.set_value(); }
            allow_cb_exit.wait();
        });

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free = chunk_sel->num_free_chunks();

    uint32_t pdev_id{UINT32_MAX};
    ASSERT_EQ(chunk_sel->allocate_init_chunks(0 /* ordinal */, 64 * Ki, pdev_id).size(), 1u);
    for (auto& c : chunk_sel->get_chunks(0)) {
        c->get_internal_chunk()->set_available_blks(0);
    }

    homestore::blk_alloc_hints hints;
    hints.application_hint = 0;
    std::thread selector([&] { (void)chunk_sel->select_chunk(1 /* nblks */, hints); });

    // The resize worker is now persisting the new chunk list (volume superblock update)
    ASSERT_EQ(cb_entered.wait_for(std::chrono::seconds(2)), std::future_status::ready);

    // quiesce_chunks() must not return while the worker can still touch the superblock.
    auto quiesced = std::async(std::launch::async, [&] { chunk_sel->quiesce_chunks(0 /* ordinal */); });
    EXPECT_EQ(quiesced.wait_for(std::chrono::milliseconds(200)), std::future_status::timeout);

    allow_cb_exit_promise.set_value();
    ASSERT_EQ(quiesced.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    selector.join();

    // After quiesce: no new resize, and the worker did not publish its chunks to the dying volume
    EXPECT_EQ(chunk_sel->select_chunk(1 /* nblks */, hints), nullptr);
    EXPECT_EQ(num_cb.load(), 1u);
    EXPECT_EQ(chunk_sel->get_chunks(0).size(), 1u);

    chunk_sel->release_chunks(0 /* ordinal */);
    wait_until([&] { return chunk_sel->num_free_chunks() == total_free; });
}

TEST_F(ChunkSelectorTest, AsyncReleaseWaitsForEvictionTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    // Stand-in for the index write-back cache eviction; blocks until the test allows it
    auto allow_evict_promise = std::make_shared< std::promise< void > >();
    std::shared_future< void > allow_evict = allow_evict_promise->get_future().share();
    auto num_evicted = std::make_shared< std::atomic< uint32_t > >(0);
    chunk_sel->set_evict_chunk_fn([allow_evict, num_evicted](const auto&) {
        allow_evict.wait();
        ++*num_evicted;
    });

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free = chunk_sel->num_free_chunks();

    uint32_t pdev_id{UINT32_MAX};
    auto ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 48 * Ki, pdev_id, false /* lazy alloc */);
    ASSERT_EQ(ids.size(), 3u);

    // release_chunks() returns without waiting for eviction, but the chunks must not be reusable until evicted
    chunk_sel->release_chunks(0 /* ordinal */);
    EXPECT_TRUE(chunk_sel->get_chunks(0).empty());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(chunk_sel->num_free_chunks(), total_free - ids.size());
    EXPECT_EQ(num_evicted->load(), 0u);

    allow_evict_promise->set_value();
    wait_until([&] { return chunk_sel->num_free_chunks() == total_free; });
    EXPECT_EQ(num_evicted->load(), ids.size());

    // The released chunks are reset and can be handed to a new volume (allocation asserts they are unowned).
    auto new_ids = chunk_sel->allocate_init_chunks(1 /* ordinal */, 160 * Ki, pdev_id, false /* lazy alloc */);
    ASSERT_EQ(new_ids.size(), total_free);
    for (auto id : ids) {
        EXPECT_NE(std::find(new_ids.begin(), new_ids.end(), id), new_ids.end());
    }
}

TEST_F(ChunkSelectorTest, ResetDirtyFreeChunksTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    auto chunks = add_chunks_per_pdev(chunk_sel, 2 /*pdevs*/, 4 /*chunks per pdev*/);

    // Volume 0 recovered chunks 0 and 1 (pdev 0); they are in use and must not be touched
    ASSERT_TRUE(chunk_sel->recover_chunks(0 /* ordinal */, 0 /* pdev */, 32 * Ki, {0, 1}));
    chunks[0]->set_available_blks(1);
    chunks[1]->set_available_blks(0);

    // Chunks 2 (pdev 0) and 5 (pdev 1) are unowned but were left with allocated blks by a crash during destroy
    chunks[2]->set_available_blks(1);
    chunks[5]->set_available_blks(0);

    chunk_sel->reset_dirty_free_chunks();

    EXPECT_EQ(chunks[0]->available_blks(), 1u);
    EXPECT_EQ(chunks[1]->available_blks(), 0u);
    for (auto& c : chunks) {
        if (c->get_chunk_id() > 1) { EXPECT_EQ(c->available_blks(), c->get_total_blks()); }
    }
    EXPECT_EQ(chunk_sel->num_free_chunks(), chunks.size() - 2);
    EXPECT_EQ(chunk_sel->get_chunks(0).size(), 2u);
}

// recover_chunks fails on a superblock listing a chunk the selector doesn't know, or when it has no chunks at all. The
// volume and index recovery paths assert on it: the listed chunks it didn't claim stay in the free pool, where the
// startup reset wipes them under the live data.
TEST_F(ChunkSelectorTest, RecoverChunksFailureTest) {
    auto empty_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});
    ASSERT_FALSE(empty_sel->recover_chunks(0 /* ordinal */, 0 /* pdev */, 16 * Ki, {0}));

    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});
    auto chunks = add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 4 /*chunks per pdev*/);

    // Chunk 2 holds the volume's data, but the superblock lists it after an unknown chunk
    chunks[2]->set_available_blks(0);
    ASSERT_FALSE(chunk_sel->recover_chunks(0 /* ordinal */, 0 /* pdev */, 64 * Ki, {0, 1, 100, 2}));

    // The failed lookup of the unknown chunk leaves no trace among the selector's chunks
    uint32_t num_chunks{0};
    chunk_sel->foreach_chunks([&num_chunks](auto const& chunk) {
        ASSERT_TRUE(chunk);
        ++num_chunks;
    });
    EXPECT_EQ(num_chunks, chunks.size());

    // Chunk 2 was never claimed, so the startup reset takes it for unowned and frees the volume's blks
    chunk_sel->reset_dirty_free_chunks();
    EXPECT_EQ(chunks[2]->available_blks(), chunks[2]->get_total_blks());
}

TEST_F(ChunkSelectorTest, ShutdownSkipsEvictionOfPendingReleaseTest) {
    auto chunk_sel =
        std::make_shared< VolumeChunkSelector >("test", [this](uint64_t, const std::vector< chunk_num_t >&) {});

    // Stand-in for the index write-back cache eviction; blocks until the test allows it
    auto evict_entered_promise = std::make_shared< std::promise< void > >();
    auto evict_entered = evict_entered_promise->get_future();
    auto allow_evict_promise = std::make_shared< std::promise< void > >();
    std::shared_future< void > allow_evict = allow_evict_promise->get_future().share();
    auto num_evicted = std::make_shared< std::atomic< uint32_t > >(0);
    chunk_sel->set_evict_chunk_fn([evict_entered_promise, allow_evict, num_evicted](const auto&) {
        if (num_evicted->fetch_add(1) == 0) { evict_entered_promise->set_value(); }
        allow_evict.wait();
    });

    add_chunks_per_pdev(chunk_sel, 1 /*pdevs*/, 10 /*chunks per pdev*/);
    const auto total_free = chunk_sel->num_free_chunks();

    uint32_t pdev_id{UINT32_MAX};
    auto ids = chunk_sel->allocate_init_chunks(0 /* ordinal */, 48 * Ki, pdev_id, false /* lazy alloc */);
    ASSERT_EQ(ids.size(), 3u);
    EXPECT_FALSE(chunk_sel->has_pending_releases());

    chunk_sel->release_chunks(0 /* ordinal */);
    EXPECT_TRUE(chunk_sel->has_pending_releases());

    // Shutdown starts while the release is evicting its first chunk
    ASSERT_EQ(evict_entered.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    chunk_sel->start_shutdown();

    // The release still runs, so shutdown has to keep waiting for it
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_TRUE(chunk_sel->has_pending_releases());
    EXPECT_EQ(chunk_sel->num_free_chunks(), total_free - ids.size());

    allow_evict_promise->set_value();
    wait_until([&] { return !chunk_sel->has_pending_releases(); });

    // Only the chunk already being evicted was evicted; the rest were just reset and returned to the free pool
    EXPECT_EQ(num_evicted->load(), 1u);
    EXPECT_EQ(chunk_sel->num_free_chunks(), total_free);
}

int main(int argc, char* argv[]) {
    int parsed_argc = argc;
    ::testing::InitGoogleTest(&parsed_argc, argv);
    SISL_OPTIONS_LOAD(parsed_argc, argv, logging, test_common_setup, test_volume_chunk_selector);
    spdlog::set_pattern("[%D %T%z] [%^%l%$] [%n] [%t] %v");
    sisl::logging::SetLogger("test_volume_chunk_selector");
    sisl::logging::SetLogPattern("[%D %T%z] [%^%L%$] [%n] [%t] %v");
    ioenvironment.with_iomgr(iomgr::iomgr_params{.num_threads = 4});

    auto ret = RUN_ALL_TESTS();
    iomanager.stop();
    return ret;
}
