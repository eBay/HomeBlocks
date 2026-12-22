// The CRAFT snapshot's wire format (craft_snapshot.hpp): id packing, the sealed header, every payload's round trip,
// and that decode() refuses anything a receiver must ask for again.

#include <cstring>
#include <atomic>
#include <thread>
#include <tuple>
#include <vector>

#include <limits>
#include <gtest/gtest.h>
#include <sisl/logging/logging.h>
#include <sisl/options/options.h>

#include <functional>
#include <map>

#include <boost/uuid/string_generator.hpp>
#include <homestore/crc.hpp>

#include "craft/craft_snapshot.hpp"
#include "craft/group_lifetime.hpp"
#include "craft/craft_snapshot_reader.hpp"
#include "hb_internal.hpp"

SISL_LOGGING_DEF(HOMEBLOCKS_LOG_MODS)
SISL_LOGGING_INIT(HOMEBLOCKS_LOG_MODS)
SISL_OPTIONS_ENABLE(logging)

using namespace homeblocks::craft_snapshot;

namespace {

control_tuple sample_tuple() {
    return control_tuple{.session_term = 7,
                         .client_token = 0xfeed,
                         .fence_term = 8,
                         .aborted_upto = 8,
                         .logged_out_term = 6,
                         .data_watermark = 100,
                         .sync_watermark = 110,
                         .empty_lsns = {101, 105},
                         .logins = {{3, 40}, {7, 90}}};
}

snapshot_meta sample_meta() {
    auto const t = sample_tuple();
    return snapshot_meta{.raft_idx = 42,
                         .digest = tuple_digest(t),
                         .tuple = t,
                         .volume_def = {1, 2, 3, 4},
                         .lba_size = 4096,
                         .total_lbas = 1000,
                         .region_lbas = 256,
                         .region_count = region_count(1000, 256)};
}

region_batch sample_batch() {
    region_batch b{.region = 2, .batch = 1, .start = 256, .end = 300, .last_in_region = true, .lba_size = 8};
    b.lbas = {{.lba = 256, .csum = 0x1111}, {.lba = 270, .csum = 0x2222}};
    b.data.resize(b.lbas.size() * b.lba_size);
    for (size_t i = 0; i < b.data.size(); ++i)
        b.data[i] = static_cast< uint8_t >(i);
    return b;
}

template < typename T >
T decode_as(std::vector< uint8_t > const& buf) {
    auto const obj = decode(buf.data(), buf.size());
    EXPECT_TRUE(obj.has_value());
    EXPECT_TRUE(obj && std::holds_alternative< T >(*obj));
    return obj ? std::get< T >(*obj) : T{};
}

} // namespace

TEST(CraftSnapshotFormat, ObjectIds) {
    EXPECT_EQ(obj_id{}.pack(), k_app_bit) << "the first application id HomeStore hands over is 1 << 63, i.e. 0 | 0";
    auto const id = obj_id{.region = 3, .batch = 9}.pack();
    ASSERT_TRUE(id);
    EXPECT_EQ(obj_id::unpack(*id), (obj_id{.region = 3, .batch = 9}));
    EXPECT_FALSE((obj_id{.region = k_max_region, .batch = k_max_batch}.pack())) << "all ones is LAST_OBJ_ID";
    EXPECT_TRUE((obj_id{.region = k_max_region, .batch = k_max_batch - 1}.pack()));
    EXPECT_FALSE((obj_id{.region = k_max_region + 1}.pack()));
    EXPECT_FALSE((obj_id{.batch = k_max_batch + 1}.pack()));
    EXPECT_FALSE(obj_id::unpack(5)) << "bit 63 clear: HomeStore's own message";
    EXPECT_FALSE(obj_id::unpack(LAST_OBJ_ID));
}

TEST(CraftSnapshotFormat, MetaRoundTrip) {
    auto const m = sample_meta();
    EXPECT_EQ(decode_as< snapshot_meta >(encode(m)), m);
}

// A served meta carries its donor as version 2. One without (a record, or a donor on an older version) stays version 1,
// so what older versions saved decodes, and decodes with a nil donor.
TEST(CraftSnapshotFormat, AMetaWithItsDonorIsVersion2) {
    auto m = sample_meta();
    auto const plain = encode(m);
    object_header h;
    std::memcpy(&h, plain.data(), sizeof(h));
    EXPECT_EQ(h.version, k_version);
    EXPECT_TRUE(decode_as< snapshot_meta >(plain).donor.is_nil());

    m.donor = boost::uuids::string_generator()("10010203-0405-0607-0809-0a0b0c0d0e15");
    auto const served = encode(m);
    std::memcpy(&h, served.data(), sizeof(h));
    EXPECT_EQ(h.version, k_version_meta_donor);
    EXPECT_EQ(served.size(), plain.size() + m.donor.size());
    EXPECT_EQ(decode_as< snapshot_meta >(served), m);
    EXPECT_NE(decode_as< snapshot_meta >(served), decode_as< snapshot_meta >(plain))
        << "another donor, another transfer";

    // Version 2 is a meta's only: a batch or trailer sealed so is refused, as is a version-2 meta without the donor's
    // bytes, or with a nil one.
    auto const reseal = [](std::vector< uint8_t > buf, uint16_t version, size_t drop = 0) {
        buf.resize(buf.size() - drop);
        object_header h;
        std::memcpy(&h, buf.data(), sizeof(h));
        h.version = version;
        h.payload_size = static_cast< uint32_t >(buf.size() - sizeof(h));
        h.payload_crc = crc32_ieee(0 /* the format's seed */, buf.data() + sizeof(h), h.payload_size);
        h.header_crc = 0;
        h.header_crc = crc32_ieee(0 /* the format's seed */, reinterpret_cast< unsigned char const* >(&h), sizeof(h));
        std::memcpy(buf.data(), &h, sizeof(h));
        return buf;
    };
    auto const trailer = reseal(encode(snapshot_trailer{.w_hi = 5}), k_version_meta_donor);
    EXPECT_FALSE(decode(trailer.data(), trailer.size()));
    auto const short_meta = reseal(plain, k_version_meta_donor);
    EXPECT_FALSE(decode(short_meta.data(), short_meta.size())) << "no donor bytes";
    auto nil = reseal(served, k_version_meta_donor);
    std::fill(nil.end() - 16, nil.end(), uint8_t{0});
    nil = reseal(nil, k_version_meta_donor);
    EXPECT_FALSE(decode(nil.data(), nil.size())) << "a nil donor";
    auto const v1_with_donor = reseal(served, k_version);
    EXPECT_FALSE(decode(v1_with_donor.data(), v1_with_donor.size())) << "version 1 has no donor";
}

// A served meta carries the donor's exposure too, as version 3, on the wire only as version 2 is.
TEST(CraftSnapshotFormat, AMetaWithItsExposureIsVersion3) {
    auto m = sample_meta();
    m.donor = boost::uuids::string_generator()("10010203-0405-0607-0809-0a0b0c0d0e15");
    auto const v2 = encode(m);
    m.exposure = {1, 2, 3, 4, 5}; // opaque here: HomeBlocksImpl's exposure image
    auto const served = encode(m);
    object_header h;
    std::memcpy(&h, served.data(), sizeof(h));
    EXPECT_EQ(h.version, k_version_meta_exposure);
    EXPECT_EQ(served.size(), v2.size() + sizeof(uint32_t) + m.exposure.size());
    EXPECT_EQ(decode_as< snapshot_meta >(served), m);
    EXPECT_TRUE(decode_as< snapshot_meta >(v2).exposure.empty()) << "version 2 carries none";

    auto const reseal = [](std::vector< uint8_t > buf, uint16_t version, size_t drop = 0) {
        buf.resize(buf.size() - drop);
        object_header h;
        std::memcpy(&h, buf.data(), sizeof(h));
        h.version = version;
        h.payload_size = static_cast< uint32_t >(buf.size() - sizeof(h));
        h.payload_crc = crc32_ieee(0 /* the format's seed */, buf.data() + sizeof(h), h.payload_size);
        h.header_crc = 0;
        h.header_crc = crc32_ieee(0 /* the format's seed */, reinterpret_cast< unsigned char const* >(&h), sizeof(h));
        std::memcpy(buf.data(), &h, sizeof(h));
        return buf;
    };
    // Version 3 is a meta's only, with all of its exposure's bytes, and a non-empty exposure; a version-2 meta carries
    // no trailing exposure.
    auto const trailer = reseal(encode(snapshot_trailer{.w_hi = 5}), k_version_meta_exposure);
    EXPECT_FALSE(decode(trailer.data(), trailer.size()));
    auto const no_exposure = reseal(v2, k_version_meta_exposure);
    EXPECT_FALSE(decode(no_exposure.data(), no_exposure.size())) << "no exposure bytes";
    auto const cut = reseal(served, k_version_meta_exposure, 1);
    EXPECT_FALSE(decode(cut.data(), cut.size())) << "an exposure cut short";
    auto empty = v2;
    empty.resize(empty.size() + sizeof(uint32_t), uint8_t{0}); // a length of 0
    empty = reseal(empty, k_version_meta_exposure);
    EXPECT_FALSE(decode(empty.data(), empty.size())) << "an empty exposure";
    auto const v2_with_exposure = reseal(served, k_version_meta_donor);
    EXPECT_FALSE(decode(v2_with_exposure.data(), v2_with_exposure.size())) << "version 2 has no exposure";
}

// A served meta carries the donor's pins at or below L too, as version 4: the exposure may be empty then, and the
// pin set may be empty (the donor holds none, which a receiver installs as such).
TEST(CraftSnapshotFormat, AMetaWithItsPinsIsVersion4) {
    auto m = sample_meta();
    m.donor = boost::uuids::string_generator()("10010203-0405-0607-0809-0a0b0c0d0e15");
    m.pins.emplace();
    auto const none = encode(m);
    object_header h;
    std::memcpy(&h, none.data(), sizeof(h));
    EXPECT_EQ(h.version, k_version_meta_pins);
    EXPECT_EQ(decode_as< snapshot_meta >(none), m) << "an empty exposure and no pins";

    m.exposure = {1, 2, 3};
    m.pins = std::vector< snapshot_pin >{{.raft_idx = 10, .digest = 0xabcd, .w = 90, .entry = 12},
                                         {.raft_idx = 30, .digest = 0x1234, .w = -1, .entry = 42}};
    auto const served = encode(m);
    EXPECT_EQ(decode_as< snapshot_meta >(served), m);
    EXPECT_FALSE(decode_as< snapshot_meta >(encode(snapshot_meta{sample_meta()})).pins) << "version 1 carries none";

    // A pin's RetainFrom follows its snapshot and is at or below L; its W is a watermark.
    auto bad = [&m](snapshot_pin p) {
        auto b = m;
        b.pins = std::vector< snapshot_pin >{p};
        auto const buf = encode(b);
        return !decode(buf.data(), buf.size());
    };
    EXPECT_TRUE(bad({.raft_idx = 0, .digest = 1, .w = 5, .entry = 3})) << "no snapshot at 0";
    EXPECT_TRUE(bad({.raft_idx = 10, .digest = 1, .w = 5, .entry = 10})) << "entry at its snapshot";
    EXPECT_TRUE(bad({.raft_idx = 10, .digest = 1, .w = 5, .entry = 43})) << "entry past L";
    EXPECT_TRUE(bad({.raft_idx = 10, .digest = 1, .w = -2, .entry = 12})) << "not a watermark";
    EXPECT_FALSE(bad({.raft_idx = 10, .digest = 1, .w = 5, .entry = 42}));

    // Cut short, or sealed as version 3, it is refused.
    auto cut = served;
    cut.resize(cut.size() - 1);
    std::memcpy(&h, cut.data(), sizeof(h));
    h.payload_size = static_cast< uint32_t >(cut.size() - sizeof(h));
    h.payload_crc = crc32_ieee(0 /* the format's seed */, cut.data() + sizeof(h), h.payload_size);
    h.header_crc = 0;
    h.header_crc = crc32_ieee(0 /* the format's seed */, reinterpret_cast< unsigned char const* >(&h), sizeof(h));
    std::memcpy(cut.data(), &h, sizeof(h));
    EXPECT_FALSE(decode(cut.data(), cut.size())) << "a pin cut short";
    auto v3 = served;
    std::memcpy(&h, v3.data(), sizeof(h));
    h.version = k_version_meta_exposure;
    h.header_crc = 0;
    h.header_crc = crc32_ieee(0 /* the format's seed */, reinterpret_cast< unsigned char const* >(&h), sizeof(h));
    std::memcpy(v3.data(), &h, sizeof(h));
    EXPECT_FALSE(decode(v3.data(), v3.size())) << "version 3 has no pins";
}

TEST(CraftSnapshotFormat, BatchAndTrailerRoundTrip) {
    auto const b = sample_batch();
    EXPECT_EQ(decode_as< region_batch >(encode(b)), b);
    region_batch empty{.region = 1, .batch = 1, .start = 0, .end = 256, .last_in_region = true, .lba_size = 4096};
    EXPECT_EQ(decode_as< region_batch >(encode(empty)), empty) << "a region with no mapped LBA is all holes";
    EXPECT_EQ(decode_as< snapshot_trailer >(encode(snapshot_trailer{.w_hi = 123})), snapshot_trailer{.w_hi = 123});
}

TEST(CraftSnapshotFormat, DigestTracksTheTuple) {
    auto t = sample_tuple();
    auto const d = tuple_digest(t);
    EXPECT_EQ(tuple_digest(t), d) << "deterministic";
    t.data_watermark = 99;
    EXPECT_NE(tuple_digest(t), d) << "same L, a different tuple: a different transfer";
    t = sample_tuple();
    t.logins.pop_back();
    EXPECT_NE(tuple_digest(t), d) << "the logins are part of it";
}

TEST(CraftSnapshotFormat, CorruptionIsRefused) {
    auto buf = encode(sample_batch());
    for (size_t pos : {size_t{0}, sizeof(object_header) - 1, sizeof(object_header) + 3, buf.size() - 1}) {
        auto bad = buf;
        bad[pos] ^= 0x40;
        EXPECT_FALSE(decode(bad.data(), bad.size())) << "byte " << pos;
    }
    EXPECT_FALSE(decode(buf.data(), buf.size() - 1)) << "truncated";
    EXPECT_FALSE(decode(buf.data(), sizeof(object_header) - 1));
    EXPECT_FALSE(decode(nullptr, 0));
}

TEST(CraftSnapshotFormat, InvalidPayloadsAreRefused) {
    auto m = sample_meta();
    m.digest ^= 1;
    EXPECT_FALSE(decode(encode(m).data(), encode(m).size())) << "digest doesn't match the tuple";

    m = sample_meta();
    m.tuple.empty_lsns = {std::max(m.tuple.data_watermark, m.tuple.sync_watermark) + 1}; // above S
    m.digest = tuple_digest(m.tuple);
    auto buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size()));

    for (auto const& logins : {std::vector< std::pair< uint64_t, int64_t > >{{7, 90}, {3, 40}},
                               std::vector< std::pair< uint64_t, int64_t > >{{3, 90}, {7, 40}}}) {
        m = sample_meta();
        m.tuple.logins = logins; // terms not ascending, or a watermark that decreases
        m.digest = tuple_digest(m.tuple);
        buf = encode(m);
        EXPECT_FALSE(decode(buf.data(), buf.size()));
    }

    // A logout of a session the tuple doesn't have: an image the receiver's restart would refuse.
    m = sample_meta();
    m.tuple.logged_out_term = 8; // session 7, logins through 7
    m.digest = tuple_digest(m.tuple);
    buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "logout of a session the tuple doesn't have";
    m.tuple.logged_out_term = 7;
    m.digest = tuple_digest(m.tuple);
    buf = encode(m);
    EXPECT_TRUE(decode(buf.data(), buf.size())) << "logout of its own session";
    m.tuple.session_term = 5;
    m.digest = tuple_digest(m.tuple);
    buf = encode(m);
    EXPECT_TRUE(decode(buf.data(), buf.size())) << "logout of a login in its history";

    // A watermark below -1, the first login's included (the RAFT parsers refuse them, and the merge doesn't parse), or
    // INT64_MAX (reserved, and the completion computes a watermark + 1).
    for (int64_t const bad : {int64_t{-2}, std::numeric_limits< int64_t >::max()}) {
        for (int which = 0; which < 3; ++which) {
            m = sample_meta();
            if (which == 0) m.tuple.data_watermark = bad;
            if (which == 1) m.tuple.sync_watermark = bad;
            if (which == 2) m.tuple.logins = {{3, bad}};
            m.digest = tuple_digest(m.tuple);
            buf = encode(m);
            EXPECT_FALSE(decode(buf.data(), buf.size())) << "watermark " << bad << ", case " << which;
        }
    }

    m = sample_meta();
    m.raft_idx = -1;
    buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "a negative raft lsn";

    m = sample_meta();
    m.region_count += 1;
    buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "region count doesn't match the geometry";

    m = sample_meta();
    m.region_lbas = 0;
    m.region_count = 0;
    buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "blocks but no region size";

    // The trailer is (region_count + 1, 0): a count of k_max_region leaves it without an ID; one less still fits.
    m = sample_meta();
    m.total_lbas = k_max_region;
    m.region_lbas = 1;
    m.region_count = region_count(m.total_lbas, m.region_lbas);
    buf = encode(m);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "no ID left for the trailer";
    m.total_lbas = k_max_region - 1;
    m.region_count = region_count(m.total_lbas, m.region_lbas);
    buf = encode(m);
    EXPECT_TRUE(decode(buf.data(), buf.size())) << "the trailer is region k_max_region";
    EXPECT_TRUE((obj_id{.region = m.region_count + 1, .batch = 0}.pack()));

    // A trailer's W_hi is a watermark: -1 (no data) is one, below isn't, k_no_trailer included.
    for (int64_t const w :
         {int64_t{-2}, snapshot_receive_sb_t::k_no_trailer, std::numeric_limits< int64_t >::max() /* the sentinel */}) {
        buf = encode(snapshot_trailer{.w_hi = w});
        EXPECT_FALSE(decode(buf.data(), buf.size())) << "trailer W_hi " << w;
    }
    buf = encode(snapshot_trailer{.w_hi = -1});
    EXPECT_TRUE(decode(buf.data(), buf.size()));

    auto b = sample_batch();
    std::swap(b.lbas[0], b.lbas[1]);
    buf = encode(b);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "LBAs not ascending";

    b = sample_batch();
    b.lbas[1].lba = b.end;
    buf = encode(b);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "an LBA outside its batch";

    b = sample_batch();
    b.lbas.clear();
    b.data.clear();
    b.end = b.start;
    b.last_in_region = false;
    buf = encode(b);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "an empty range: a run of them would pass k_max_batch";

    b = sample_batch();
    b.batch = k_max_batch;
    b.last_in_region = false;
    buf = encode(b);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "batch k_max_batch not its region's last: no ID follows it";
    b.last_in_region = true;
    buf = encode(b);
    EXPECT_TRUE(decode(buf.data(), buf.size())) << "batch k_max_batch ending its region";

    b = sample_batch();
    b.region = 0;
    buf = encode(b);
    EXPECT_FALSE(decode(buf.data(), buf.size())) << "region 0 is the meta object";
}

TEST(CraftSnapshotFormat, RegionGeometry) {
    EXPECT_EQ(region_count(1000, 256), 4u);
    EXPECT_EQ(region_count(1024, 256), 4u);
    EXPECT_EQ(region_count(0, 256), 0u);
    EXPECT_EQ(region_range(1, 1000, 256), (std::pair< lba_t, lba_t >{0, 256}));
    EXPECT_EQ(region_range(4, 1000, 256), (std::pair< lba_t, lba_t >{768, 1000})) << "the last region is shorter";
    EXPECT_EQ(region_range(5, 1000, 256), (std::pair< lba_t, lba_t >{0, 0}));
    EXPECT_EQ(region_range(0, 1000, 256), (std::pair< lba_t, lba_t >{0, 0}));
    // A region size near 2^64 doesn't wrap: one region, the whole volume.
    auto const huge = std::numeric_limits< uint64_t >::max();
    EXPECT_EQ(region_count(256, huge), 1u);
    EXPECT_EQ(region_range(1, 256, huge), (std::pair< lba_t, lba_t >{0, 256}));
    EXPECT_EQ(region_count(huge, huge), 1u);
}

// ── the donor's reader ──────────────────────────────────────────────────────

namespace {

constexpr homestore::csum_t k_seed = 0x8005;
constexpr uint32_t k_lba = 8;

// A volume in memory: blocks on chunk 1, an index of lba -> {block, checksum}. Hooks let a test change the volume
// while a read is in flight.
struct fake_volume : snapshot_source {
    uint64_t lbas{0};
    int64_t append_lsn{0};
    std::map< homestore::blk_num_t, std::vector< uint8_t > > blocks;
    std::map< lba_t, index_entry > index;
    homestore::blk_num_t next_blk{100};
    int block_reads{0};
    uint64_t index_lbas_read{0}; // LBAs the index reads covered
    bool fail_reads{false};
    std::function< void() > before_read{};
    uint64_t epoch{0};
    int frees_during_reads{0}; // block reads that see a free happen, one each

    uint32_t lba_size() const override { return k_lba; }
    uint64_t total_lbas() const override { return lbas; }
    int64_t last_append_lsn() const override { return append_lsn; }
    uint64_t free_epoch() const override { return epoch; }
    std::optional< std::vector< index_entry > > read_index(lba_t start, lba_t end) override {
        index_lbas_read += end - start;
        std::vector< index_entry > out;
        for (auto it = index.lower_bound(start); it != index.end() && it->first < end; ++it)
            out.push_back(it->second);
        return out;
    }
    bool read_blocks(homestore::blk_id const& b, uint8_t* buf) override {
        ++block_reads;
        if (fail_reads) return false;
        if (auto hook = std::exchange(before_read, nullptr)) hook();
        if (frees_during_reads > 0) {
            --frees_during_reads;
            ++epoch;
        }
        for (homestore::blk_count_t i = 0; i < b.blk_count(); ++i) {
            auto const& blk = blocks.at(b.blk_num() + i);
            std::copy(blk.begin(), blk.end(), buf + i * k_lba);
        }
        return true;
    }

    // Maps lba to a new block holding `fill`.
    void write(lba_t lba, uint8_t fill) {
        std::vector< uint8_t > d(k_lba, fill);
        auto const blk = next_blk++;
        blocks[blk] = d;
        index[lba] = index_entry{
            .lba = lba, .blkid = homestore::blk_id{blk, 1, 1}, .csum = crc16_t10dif(k_seed, d.data(), d.size())};
    }
};

snapshot_meta meta_for(fake_volume const& v, uint64_t region_lbas) {
    auto const t = sample_tuple();
    return snapshot_meta{.raft_idx = 9,
                         .digest = tuple_digest(t),
                         .tuple = t,
                         .lba_size = k_lba,
                         .total_lbas = v.lbas,
                         .region_lbas = region_lbas,
                         .region_count = region_count(v.lbas, region_lbas)};
}

uint64_t id(uint64_t r, uint32_t b) { return *obj_id{.region = r, .batch = b}.pack(); }

// Walks a whole transfer the way a receiver with no prior state does; returns the objects in order.
std::vector< snapshot_object > walk(snapshot_reader& rd, size_t max_objects = 1000) {
    std::vector< snapshot_object > out;
    uint64_t next = id(0, 0);
    while (out.size() < max_objects) {
        auto const r = rd.serve(next);
        if (r.st == snapshot_reader::status::last) break;
        EXPECT_EQ(r.st, snapshot_reader::status::ok);
        if (r.st != snapshot_reader::status::ok) break;
        auto obj = decode(r.blob.data(), r.blob.size());
        EXPECT_TRUE(obj);
        if (!obj) break;
        out.push_back(*obj);
        if (std::holds_alternative< snapshot_meta >(*obj)) {
            auto const& m = std::get< snapshot_meta >(*obj);
            next = m.region_count > 0 ? id(1, 1) : id(1, 0);
        } else if (std::holds_alternative< region_batch >(*obj)) {
            auto const& b = std::get< region_batch >(*obj);
            auto const regions = std::get< snapshot_meta >(out.front()).region_count;
            next = !b.last_in_region ? id(b.region, b.batch + 1)
                                     : (b.region < regions ? id(b.region + 1, 1) : id(regions + 1, 0));
        } else {
            next = LAST_OBJ_ID;
        }
    }
    return out;
}

// The volume a transfer describes: lba -> data of the mapped LBAs.
std::map< lba_t, std::vector< uint8_t > > rebuilt(std::vector< snapshot_object > const& objs) {
    std::map< lba_t, std::vector< uint8_t > > vol;
    for (auto const& o : objs) {
        if (!std::holds_alternative< region_batch >(o)) continue;
        auto const& b = std::get< region_batch >(o);
        for (lba_t l = b.start; l < b.end; ++l)
            vol.erase(l); // the batch is the range exactly
        for (size_t i = 0; i < b.lbas.size(); ++i)
            vol[b.lbas[i].lba] = std::vector< uint8_t >(b.data.begin() + i * k_lba, b.data.begin() + (i + 1) * k_lba);
    }
    return vol;
}

std::map< lba_t, std::vector< uint8_t > > contents(fake_volume const& v) {
    std::map< lba_t, std::vector< uint8_t > > out;
    for (auto const& [lba, e] : v.index)
        out[lba] = v.blocks.at(e.blkid.blk_num());
    return out;
}

} // namespace

TEST(CraftSnapshotReader, AWholeTransferCarriesTheVolume) {
    fake_volume v;
    v.lbas = 40;
    v.append_lsn = 77;
    for (lba_t l : {0, 1, 2, 3, 9, 15, 16, 17, 31, 39})
        v.write(l, static_cast< uint8_t >(l + 1));
    snapshot_reader rd{meta_for(v, 16), v, 3 * k_lba, k_seed}; // regions of 16 LBAs, batches of 3 LBAs
    auto const objs = walk(rd);
    ASSERT_GE(objs.size(), 3u);
    EXPECT_EQ(std::get< snapshot_meta >(objs.front()), meta_for(v, 16));
    EXPECT_EQ(std::get< snapshot_trailer >(objs.back()).w_hi, 77);
    for (auto const& o : objs) {
        if (std::holds_alternative< region_batch >(o)) { EXPECT_LE(std::get< region_batch >(o).lbas.size(), 3u); }
    }
    EXPECT_EQ(rebuilt(objs), contents(v));
    EXPECT_LT(v.block_reads, 10) << "contiguous blocks are read as one run";
}

// A batch reads about the index it carries: in a dense region, the budget and one LBA past it; in a sparse one, windows
// that grow, so it isn't swept a few LBAs at a time, and none reaching far past the batch's end.
TEST(CraftSnapshotReader, ABatchReadsAboutTheIndexItCarries) {
    fake_volume v;
    v.lbas = 1 << 20;
    for (lba_t l = 0; l < 4096; ++l)
        v.write(l, 0x1); // dense
    for (lba_t l = 4096; l < v.lbas; l += 1000)
        v.write(l, 0x2);                                           // sparse
    snapshot_reader rd{meta_for(v, v.lbas), v, 8 * k_lba, k_seed}; // one region, batches of 8 LBAs
    ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);

    auto const dense = rd.serve(id(1, 1));
    ASSERT_EQ(dense.st, snapshot_reader::status::ok);
    auto const d = std::get< region_batch >(*decode(dense.blob.data(), dense.blob.size()));
    EXPECT_EQ(d.lbas.size(), 8u);
    EXPECT_EQ(v.index_lbas_read, 9u) << "the budget and one LBA past it";

    // Batches up to the dense run's end, then the first sparse one.
    uint32_t batch = 2;
    lba_t end = d.end;
    while (end < 4096) {
        auto const r = rd.serve(id(1, batch++));
        ASSERT_EQ(r.st, snapshot_reader::status::ok);
        end = std::get< region_batch >(*decode(r.blob.data(), r.blob.size())).end;
    }
    v.index_lbas_read = 0;
    auto const sparse = rd.serve(id(1, batch));
    ASSERT_EQ(sparse.st, snapshot_reader::status::ok);
    auto const s = std::get< region_batch >(*decode(sparse.blob.data(), sparse.blob.size()));
    EXPECT_EQ(s.lbas.size(), 8u);
    auto const span = s.end - s.start; // about 8000 LBAs
    EXPECT_LE(v.index_lbas_read, 4 * span) << "windows grow, and none reaches far past the batch";
}

TEST(CraftSnapshotReader, AnEmptyVolumeIsMetaThenTrailer) {
    fake_volume v;
    auto const meta = meta_for(v, 16);
    snapshot_reader rd{meta, v, 64, k_seed};
    auto const objs = walk(rd);
    ASSERT_EQ(objs.size(), 2u);
    EXPECT_TRUE(std::holds_alternative< snapshot_trailer >(objs.back()));
}

// A receiver that installed every region before a restart resumes at the trailer: a fresh reader (a restarted or new
// donor) serves it after the metadata, not only after the last region.
TEST(CraftSnapshotReader, AFreshReaderServesTheTrailerAsAResumeCursor) {
    fake_volume v;
    v.lbas = 32;
    v.append_lsn = 9;
    auto const meta = meta_for(v, 16); // regions 1 and 2, the trailer 3|0
    snapshot_reader rd{meta, v, 64 * k_lba, k_seed};
    ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
    auto const trailer = rd.serve(id(meta.region_count + 1, 0));
    ASSERT_EQ(trailer.st, snapshot_reader::status::ok);
    EXPECT_EQ(std::get< snapshot_trailer >(*decode(trailer.blob.data(), trailer.blob.size())).w_hi, 9);
    v.append_lsn = 100; // a write after the trailer went out
    EXPECT_EQ(rd.trailer_w_hi(), 9) << "the bound sent, not the tail now";
}

// A block freed between the index read and the block reads may hold another LBA's bytes with a matching checksum:
// the batch is built again, and given up (asked again) if frees keep coming.
TEST(CraftSnapshotReader, ABatchReadAcrossABlockFreeIsBuiltAgain) {
    fake_volume v;
    v.lbas = 16;
    v.write(1, 0xaa);
    auto const meta = meta_for(v, 16);
    {
        snapshot_reader rd{meta, v, 64 * k_lba, k_seed};
        ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
        v.frees_during_reads = 1;
        EXPECT_EQ(rd.serve(id(1, 1)).st, snapshot_reader::status::ok);
        EXPECT_EQ(rd.checksum_retries(), 1u);
    }
    {
        snapshot_reader rd{meta, v, 64 * k_lba, k_seed};
        ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
        v.frees_during_reads = 100;
        EXPECT_EQ(rd.serve(id(1, 1)).st, snapshot_reader::status::error);
    }
}

TEST(CraftSnapshotReader, AResendRebuildsTheSameRange) {
    fake_volume v;
    v.lbas = 16;
    for (lba_t l = 0; l < 10; ++l)
        v.write(l, 0x10);
    snapshot_reader rd{meta_for(v, 16), v, 4 * k_lba, k_seed};
    ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
    auto const first = rd.serve(id(1, 1));
    auto const second = rd.serve(id(1, 2));
    v.write(5, 0x55); // lands in batch 2's range
    auto const again = rd.serve(id(1, 2));
    ASSERT_EQ(again.st, snapshot_reader::status::ok);
    EXPECT_EQ(rd.resends(), 1u);
    auto const b2 = std::get< region_batch >(*decode(second.blob.data(), second.blob.size()));
    auto const b2r = std::get< region_batch >(*decode(again.blob.data(), again.blob.size()));
    EXPECT_EQ(b2.start, b2r.start);
    EXPECT_EQ(b2.end, b2r.end);
    EXPECT_NE(b2.data, b2r.data) << "the range is read again, live";
    (void)first;
}

// A resend reads within the range it was first served with and within the budget: LBAs unmapped since don't stretch it
// past its first end, and LBAs mapped since cut it where a first send would. The next batch starts where it ended
// (the receiver checks only that a batch starts where the one before it ended).
TEST(CraftSnapshotReader, AResendStaysWithinItsRangeAndTheBudget) {
    fake_volume v;
    v.lbas = 16;
    for (lba_t l : {0, 4, 8})
        v.write(l, 0x10);
    snapshot_reader rd{meta_for(v, 16), v, 2 * k_lba, k_seed};
    ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
    auto const range = [](snapshot_reader::reply const& r) {
        auto const b = std::get< region_batch >(*decode(r.blob.data(), r.blob.size()));
        return std::tuple{b.start, b.end, b.lbas.size(), b.last_in_region};
    };
    auto const first = rd.serve(id(1, 1));
    ASSERT_EQ(first.st, snapshot_reader::status::ok);
    EXPECT_EQ(range(first), std::tuple(lba_t{0}, lba_t{8}, size_t{2}, false));

    v.index.erase(4); // built anew, the batch would now take 0 and 8, and the whole region
    auto const removed = rd.serve(id(1, 1));
    ASSERT_EQ(removed.st, snapshot_reader::status::ok);
    EXPECT_EQ(range(removed), std::tuple(lba_t{0}, lba_t{8}, size_t{1}, false)) << "not stretched past its first end";

    v.write(2, 0x22);
    v.write(4, 0x24); // three mapped in [0, 8): over the budget of two
    auto const inserted = rd.serve(id(1, 1));
    ASSERT_EQ(inserted.st, snapshot_reader::status::ok);
    EXPECT_EQ(range(inserted), std::tuple(lba_t{0}, lba_t{4}, size_t{2}, false)) << "cut at the budget";

    auto const next = rd.serve(id(1, 2));
    ASSERT_EQ(next.st, snapshot_reader::status::ok);
    EXPECT_EQ(std::get< 0 >(range(next)), lba_t{4}) << "the next batch starts where the resend ended";
    EXPECT_EQ(rd.resends(), 2u);
}

// The group's snapshot work: a hold is refused once the group leaves, and leave() returns only once every hold given
// before has ended, nested ones included, so nothing a callback saves outlives the teardown's removal.
TEST(CraftGroupLifetime, LeaveRefusesNewHoldsAndWaitsForThoseGiven) {
    homeblocks::craft_snapshot::group_lifetime life;
    auto outer = life.enter();
    ASSERT_TRUE(outer);
    auto inner = life.enter();
    ASSERT_TRUE(inner);
    std::atomic< bool > left{false};
    std::thread teardown{[&] {
        life.leave(std::chrono::milliseconds{5}, [](uint64_t) {});
        left = true;
    }};
    while (!life.leaving())
        std::this_thread::yield();
    EXPECT_FALSE(life.enter()) << "refused once leaving";
    std::this_thread::sleep_for(std::chrono::milliseconds{30});
    EXPECT_FALSE(left) << "a hold given before is still running";
    inner = {};
    std::this_thread::sleep_for(std::chrono::milliseconds{30});
    EXPECT_FALSE(left);
    auto moved = std::move(outer);
    EXPECT_FALSE(outer);
    moved = {};
    teardown.join();
    EXPECT_TRUE(left);
    EXPECT_FALSE(life.enter());
}

TEST(CraftSnapshotReader, CursorRules) {
    fake_volume v;
    v.lbas = 64;
    for (lba_t l = 0; l < 64; l += 2)
        v.write(l, 1);
    snapshot_reader rd{meta_for(v, 16), v, 2 * k_lba, k_seed};
    EXPECT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
    EXPECT_EQ(rd.serve(id(1, 3)).st, snapshot_reader::status::bad_cursor) << "a batch whose start isn't known yet";
    EXPECT_EQ(rd.serve(id(3, 1)).st, snapshot_reader::status::ok) << "a receiver resuming at region 3";
    EXPECT_EQ(rd.serve(id(3, 2)).st, snapshot_reader::status::ok);
    EXPECT_EQ(rd.serve(id(2, 1)).st, snapshot_reader::status::ok) << "or restarting an earlier region";
    EXPECT_EQ(rd.serve(id(9, 1)).st, snapshot_reader::status::bad_cursor) << "no region 9";
    EXPECT_EQ(rd.serve(5).st, snapshot_reader::status::bad_cursor) << "not an application id";
    EXPECT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok) << "0 | 0 always starts over";
    EXPECT_EQ(rd.serve(LAST_OBJ_ID).st, snapshot_reader::status::last);
}

TEST(CraftSnapshotReader, ABlockReusedMidReadIsReadAgain) {
    fake_volume v;
    v.lbas = 16;
    v.write(3, 0x33);
    snapshot_reader rd{meta_for(v, 16), v, 64, k_seed};
    // While the batch's read is in flight, lba 3 is overwritten and its old block reused for other data.
    v.before_read = [&v] {
        auto const old = v.index.at(3).blkid.blk_num();
        v.write(3, 0x44);
        v.blocks[old].assign(k_lba, 0xEE);
    };
    auto const objs = walk(rd);
    EXPECT_GE(rd.checksum_retries(), 1u);
    EXPECT_EQ(rebuilt(objs), contents(v)) << "the newer version is sent, never the reused block";
}

TEST(CraftSnapshotReader, AnLbaUnmappedMidReadBecomesAHole) {
    fake_volume v;
    v.lbas = 16;
    v.write(3, 0x33);
    v.write(4, 0x34);
    snapshot_reader rd{meta_for(v, 16), v, 64, k_seed};
    v.before_read = [&v] {
        v.blocks[v.index.at(3).blkid.blk_num()].assign(k_lba, 0); // freed and zeroed
        v.index.erase(3);
    };
    auto const objs = walk(rd);
    EXPECT_EQ(rebuilt(objs), contents(v));
}

TEST(CraftSnapshotReader, ReadFailuresAndLastingCorruptionAreErrors) {
    fake_volume v;
    v.lbas = 16;
    v.write(1, 0x11);
    snapshot_reader rd{meta_for(v, 16), v, 64, k_seed};
    ASSERT_EQ(rd.serve(id(0, 0)).st, snapshot_reader::status::ok);
    v.fail_reads = true;
    EXPECT_EQ(rd.serve(id(1, 1)).st, snapshot_reader::status::error);
    v.fail_reads = false;
    EXPECT_EQ(rd.serve(id(1, 1)).st, snapshot_reader::status::ok) << "the same id asked again succeeds";

    v.blocks[v.index.at(1).blkid.blk_num()][0] ^= 0xFF; // corrupt on disk, the index unchanged
    EXPECT_EQ(rd.serve(id(1, 1)).st, snapshot_reader::status::error);
}

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    SISL_OPTIONS_LOAD(argc, argv, logging);
    return RUN_ALL_TESTS();
}
