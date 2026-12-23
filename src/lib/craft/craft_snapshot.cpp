#include "craft_snapshot.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <type_traits>

#include <homestore/crc.hpp>
#include <sisl/logging/logging.h>

namespace homeblocks::craft_snapshot {

namespace {

constexpr uint32_t k_crc32_seed = 0;

// Fixed-width little-endian fields, appended in order. Every payload is built and read with these two, so the layout
// is the order of the calls.
class writer {
public:
    template < typename T >
    void put(T v) {
        static_assert(std::is_trivially_copyable_v< T >);
        auto const off = buf_.size();
        buf_.resize(off + sizeof(T));
        std::memcpy(buf_.data() + off, &v, sizeof(T));
    }
    void put_bytes(uint8_t const* p, size_t n) { buf_.insert(buf_.end(), p, p + n); }
    std::vector< uint8_t > take() { return std::move(buf_); }

private:
    std::vector< uint8_t > buf_;
};

class reader {
public:
    reader(uint8_t const* p, size_t n) : p_{p}, n_{n} {}

    template < typename T >
    bool get(T& v) {
        static_assert(std::is_trivially_copyable_v< T >);
        if (n_ - off_ < sizeof(T)) return false;
        std::memcpy(&v, p_ + off_, sizeof(T));
        off_ += sizeof(T);
        return true;
    }
    bool get_bytes(std::vector< uint8_t >& out, size_t n) {
        if (n_ - off_ < n) return false;
        out.assign(p_ + off_, p_ + off_ + n);
        off_ += n;
        return true;
    }
    size_t left() const { return n_ - off_; }
    bool done() const { return off_ == n_; }

private:
    uint8_t const* p_;
    size_t n_;
    size_t off_{0};
};

void put_tuple(writer& w, control_tuple const& t) {
    w.put(t.session_term);
    w.put(t.client_token);
    w.put(t.fence_term);
    w.put(t.aborted_upto);
    w.put(t.logged_out_term);
    w.put(t.data_watermark);
    w.put(t.sync_watermark);
    w.put(static_cast< uint32_t >(t.empty_lsns.size()));
    for (auto const lsn : t.empty_lsns)
        w.put(lsn);
    w.put(static_cast< uint32_t >(t.logins.size()));
    for (auto const& [term, watermark] : t.logins) {
        w.put(term);
        w.put(watermark);
    }
}

bool get_tuple(reader& r, control_tuple& t) {
    uint32_t n{0};
    if (!(r.get(t.session_term) && r.get(t.client_token) && r.get(t.fence_term) && r.get(t.aborted_upto) &&
          r.get(t.logged_out_term) && r.get(t.data_watermark) && r.get(t.sync_watermark) && r.get(n)))
        return false;
    if (r.left() / sizeof(int64_t) < n) return false;
    t.empty_lsns.resize(n);
    for (auto& lsn : t.empty_lsns)
        if (!r.get(lsn)) return false;
    if (!r.get(n) || r.left() / (sizeof(uint64_t) + sizeof(int64_t)) < n) return false;
    t.logins.resize(n);
    for (auto& [term, watermark] : t.logins)
        if (!(r.get(term) && r.get(watermark))) return false;
    return true;
}

// W, S and every login's watermark are LSNs or -1 (none), as the RAFT entries' parsers require, and below INT64_MAX
// (valid_watermark()): the receiver merges
// the logins without parsing them again, and a watermark of -2 would make dropped_by_login_locked() drop every slot of
// an earlier session. The Empty verdicts are ascending, not negative, and at or below max(W, S); the logins have
// ascending terms and watermarks that never decrease, as CraftReplDev's (dropped_by_login_locked() relies on both).
bool valid_tuple(control_tuple const& t) {
    if (!valid_watermark(t.data_watermark) || !valid_watermark(t.sync_watermark)) return false;
    for (auto const& [term, watermark] : t.logins)
        if (!valid_watermark(watermark)) return false;
    int64_t prev = -1;
    for (auto const lsn : t.empty_lsns) {
        if (lsn <= prev || lsn > std::max(t.data_watermark, t.sync_watermark)) return false;
        prev = lsn;
    }
    for (size_t i = 1; i < t.logins.size(); ++i) {
        if (t.logins[i].first <= t.logins[i - 1].first || t.logins[i].second < t.logins[i - 1].second) return false;
    }
    // A logout ends a session the tuple has: its own, or one in its login history. The receiver's image requires it of
    // the merged state (decode_durable_state()), and the merge only raises the terms on both sides, so a tuple that
    // holds it keeps it; one that doesn't would install an image the restart refuses, faulting the replica.
    if (t.logged_out_term > std::max(t.session_term, t.logins.empty() ? uint64_t{0} : t.logins.back().first))
        return false;
    return true;
}

std::vector< uint8_t > seal(msg_type type, std::vector< uint8_t > payload, uint16_t version = k_version) {
    RELEASE_ASSERT(payload.size() <= std::numeric_limits< uint32_t >::max(), "snapshot object of {} bytes",
                   payload.size());
    object_header h;
    h.version = version;
    h.type = static_cast< uint8_t >(type);
    h.payload_size = static_cast< uint32_t >(payload.size());
    h.payload_crc = crc32_ieee(k_crc32_seed, payload.data(), payload.size());
    h.header_crc = 0;
    h.header_crc = crc32_ieee(k_crc32_seed, reinterpret_cast< unsigned char const* >(&h), sizeof(h));
    std::vector< uint8_t > out(sizeof(h) + payload.size());
    std::memcpy(out.data(), &h, sizeof(h));
    if (!payload.empty()) std::memcpy(out.data() + sizeof(h), payload.data(), payload.size());
    return out;
}

std::optional< snapshot_object > decode_meta(reader& r, uint16_t version) {
    snapshot_meta m;
    uint32_t def_len{0};
    if (!(r.get(m.raft_idx) && r.get(m.digest) && get_tuple(r, m.tuple) && r.get(m.lba_size) && r.get(m.total_lbas) &&
          r.get(m.region_lbas) && r.get(m.region_count) && r.get(def_len) && r.get_bytes(m.volume_def, def_len)))
        return std::nullopt;
    if (version >= k_version_meta_donor) {
        std::vector< uint8_t > donor;
        if (!r.get_bytes(donor, m.donor.size())) return std::nullopt;
        std::copy(donor.begin(), donor.end(), m.donor.begin());
        if (m.donor.is_nil()) return std::nullopt; // versions 2 and 3 only carry one
    }
    if (version >= k_version_meta_exposure) {
        uint32_t exposure_len{0};
        if (!(r.get(exposure_len) && r.get_bytes(m.exposure, exposure_len))) return std::nullopt;
        if (version == k_version_meta_exposure && m.exposure.empty()) return std::nullopt; // version 3 carries one
    }
    if (version >= k_version_meta_pins) {
        uint32_t count{0};
        auto& image = m.pins.emplace();
        if (!(r.get(image.upto) && r.get(count))) return std::nullopt;
        auto& pins = image.pins;
        for (uint32_t i = 0; i < count; ++i) {
            snapshot_pin p;
            std::vector< uint8_t > owner;
            if (!(r.get_bytes(owner, 16) && r.get(p.w) && r.get(p.entry))) return std::nullopt;
            std::copy(owner.begin(), owner.end(), p.owner.begin());
            pins.push_back(p);
        }
    }
    if (!r.done()) return std::nullopt;
    if (m.raft_idx < 0 || !valid_tuple(m.tuple) || tuple_digest(m.tuple) != m.digest) return std::nullopt;
    // The pins reflect the log at least to L; each pin's RetainOwner is at or below what they reflect, each owner's
    // once.
    if (m.pins) {
        auto const& pins = m.pins->pins;
        if (m.pins->upto < m.raft_idx) return std::nullopt;
        for (size_t i = 0; i < pins.size(); ++i) {
            auto const& p = pins[i];
            if (p.owner.is_nil() || p.entry < 1 || p.entry > m.pins->upto || !valid_watermark(p.w)) return std::nullopt;
            for (size_t j = 0; j < i; ++j)
                if (pins[j].owner == p.owner) return std::nullopt;
        }
    }
    // A volume with blocks needs a region size: region_count() is 0 for region_lbas == 0, so the count check alone
    // would accept a meta whose regions the receiver can never ask for.
    if (m.lba_size == 0 || (m.total_lbas > 0 && m.region_lbas == 0) ||
        m.region_count != region_count(m.total_lbas, m.region_lbas))
        return std::nullopt;
    // The trailer is object (region_count + 1, 0), so region_count + 1 must be an encodable region: a larger count
    // leaves the mandatory trailer without an ID the receiver can ask for.
    if (m.region_count >= k_max_region) return std::nullopt;
    return m;
}

std::optional< snapshot_object > decode_batch(reader& r) {
    region_batch b;
    uint8_t last{0};
    uint32_t n{0};
    if (!(r.get(b.region) && r.get(b.batch) && r.get(b.start) && r.get(b.end) && r.get(last) && r.get(b.lba_size) &&
          r.get(n)))
        return std::nullopt;
    // A batch covers some range (an empty one would let a sequence of them advance past k_max_batch), and the batch
    // numbered k_max_batch ends its region, since no ID follows it.
    if (b.region == 0 || b.region > k_max_region || b.batch == 0 || b.batch > k_max_batch || b.start >= b.end ||
        last > 1 || b.lba_size == 0 || (b.batch == k_max_batch && last != 1))
        return std::nullopt;
    b.last_in_region = last == 1;
    // The donor's cap (k_max_batch_bytes), held here too before anything is allocated: the install copies a batch's
    // runs into buffers of their own, so a larger one costs a multiple of what came.
    if (static_cast< uint64_t >(n) * b.lba_size > k_max_batch_bytes) return std::nullopt;
    if (r.left() / (sizeof(lba_t) + sizeof(homestore::csum_t)) < n) return std::nullopt;
    b.lbas.resize(n);
    lba_t next = b.start;
    for (auto& e : b.lbas) {
        if (!(r.get(e.lba) && r.get(e.csum))) return std::nullopt;
        if (e.lba < next || e.lba >= b.end) return std::nullopt; // ascending, inside the batch
        next = e.lba + 1;
    }
    if (r.left() != static_cast< size_t >(n) * b.lba_size) return std::nullopt;
    if (!r.get_bytes(b.data, r.left())) return std::nullopt;
    return b;
}

std::optional< snapshot_object > decode_trailer(reader& r) {
    snapshot_trailer t;
    if (!(r.get(t.w_hi) && r.done())) return std::nullopt;
    // A watermark (valid_watermark()): the receive record keeps k_no_trailer (below -1) for a trailer not received yet,
    // so a trailer carrying it would read as missing once the transfer had ended; and the completion may persist W_hi
    // as the read gate, where INT64_MAX is the unfinished install's sentinel.
    if (!valid_watermark(t.w_hi)) return std::nullopt;
    return t;
}

} // namespace

// ── ids ─────────────────────────────────────────────────────────────────────

std::optional< uint64_t > obj_id::pack() const {
    if (region > k_max_region || batch > k_max_batch) return std::nullopt;
    auto const id = k_app_bit | (region << 15) | batch;
    if (id == LAST_OBJ_ID) return std::nullopt; // all ones is the end marker
    return id;
}

std::optional< obj_id > obj_id::unpack(uint64_t id) {
    if ((id & k_app_bit) == 0 || id == LAST_OBJ_ID) return std::nullopt;
    return obj_id{.region = (id >> 15) & k_max_region, .batch = static_cast< uint32_t >(id & k_max_batch)};
}

// ── payloads ────────────────────────────────────────────────────────────────

uint32_t tuple_digest(control_tuple const& t) {
    writer w;
    put_tuple(w, t);
    auto const bytes = w.take();
    return crc32_ieee(k_crc32_seed, bytes.data(), bytes.size());
}

std::vector< uint8_t > encode(snapshot_meta const& m) {
    writer w;
    w.put(m.raft_idx);
    w.put(m.digest);
    put_tuple(w, m.tuple);
    w.put(m.lba_size);
    w.put(m.total_lbas);
    w.put(m.region_lbas);
    w.put(m.region_count);
    w.put(static_cast< uint32_t >(m.volume_def.size()));
    w.put_bytes(m.volume_def.data(), m.volume_def.size());
    if (m.donor.is_nil()) {
        // An exposure and pins are stamped with the donor, as the meta is served: never alone.
        RELEASE_ASSERT(m.exposure.empty() && !m.pins,
                       "a snapshot meta with an exposure of {} bytes or pins and no donor", m.exposure.size());
        return seal(msg_type::meta, w.take());
    }
    std::vector< uint8_t > const donor(m.donor.begin(), m.donor.end()); // uuid's layout differs across Boost versions
    w.put_bytes(donor.data(), donor.size());
    if (!m.pins) {
        if (m.exposure.empty()) return seal(msg_type::meta, w.take(), k_version_meta_donor);
        w.put(static_cast< uint32_t >(m.exposure.size()));
        w.put_bytes(m.exposure.data(), m.exposure.size());
        return seal(msg_type::meta, w.take(), k_version_meta_exposure);
    }
    w.put(static_cast< uint32_t >(m.exposure.size()));
    w.put_bytes(m.exposure.data(), m.exposure.size());
    w.put(m.pins->upto);
    w.put(static_cast< uint32_t >(m.pins->pins.size()));
    for (auto const& p : m.pins->pins) {
        std::vector< uint8_t > const owner(p.owner.begin(), p.owner.end());
        w.put_bytes(owner.data(), owner.size());
        w.put(p.w);
        w.put(p.entry);
    }
    return seal(msg_type::meta, w.take(), k_version_meta_pins);
}

std::vector< uint8_t > encode(region_batch const& b) {
    RELEASE_ASSERT(b.data.size() == b.lbas.size() * b.lba_size, "batch data of {} bytes for {} LBAs of {}",
                   b.data.size(), b.lbas.size(), b.lba_size);
    writer w;
    w.put(b.region);
    w.put(b.batch);
    w.put(b.start);
    w.put(b.end);
    w.put(static_cast< uint8_t >(b.last_in_region ? 1 : 0));
    w.put(b.lba_size);
    w.put(static_cast< uint32_t >(b.lbas.size()));
    for (auto const& e : b.lbas) {
        w.put(e.lba);
        w.put(e.csum);
    }
    w.put_bytes(b.data.data(), b.data.size());
    return seal(msg_type::region_batch, w.take());
}

std::vector< uint8_t > encode(snapshot_trailer const& t) {
    writer w;
    w.put(t.w_hi);
    return seal(msg_type::trailer, w.take());
}

std::optional< snapshot_object > decode(uint8_t const* buf, size_t len) {
    if (buf == nullptr || len < sizeof(object_header)) return std::nullopt;
    object_header h;
    std::memcpy(&h, buf, sizeof(h));
    auto const stored_crc = h.header_crc;
    h.header_crc = 0;
    if (crc32_ieee(k_crc32_seed, reinterpret_cast< unsigned char const* >(&h), sizeof(h)) != stored_crc)
        return std::nullopt;
    bool const is_meta = static_cast< msg_type >(h.type) == msg_type::meta;
    bool const known_version = h.version == k_version ||
        (is_meta &&
         (h.version == k_version_meta_donor || h.version == k_version_meta_exposure ||
          h.version == k_version_meta_pins));
    if (h.magic != k_magic || !known_version || len - sizeof(h) != h.payload_size) return std::nullopt;
    auto const* payload = buf + sizeof(h);
    if (crc32_ieee(k_crc32_seed, payload, h.payload_size) != h.payload_crc) return std::nullopt;
    reader r{payload, h.payload_size};
    switch (static_cast< msg_type >(h.type)) {
    case msg_type::meta:
        return decode_meta(r, h.version);
    case msg_type::region_batch:
        return decode_batch(r);
    case msg_type::trailer:
        return decode_trailer(r);
    }
    return std::nullopt;
}

// ── geometry ────────────────────────────────────────────────────────────────

uint64_t region_count(uint64_t total_lbas, uint64_t region_lbas) {
    if (total_lbas == 0 || region_lbas == 0) return 0;
    // Not (total + region - 1) / region, which wraps for a region size near 2^64 (a decoded one is untrusted).
    return total_lbas / region_lbas + (total_lbas % region_lbas != 0 ? 1 : 0);
}

std::pair< lba_t, lba_t > region_range(uint64_t r, uint64_t total_lbas, uint64_t region_lbas) {
    if (r == 0 || r > region_count(total_lbas, region_lbas)) return {0, 0};
    // r is at most region_count(), so start is below total_lbas; the end from the remaining length, which can't wrap.
    auto const start = (r - 1) * region_lbas;
    return {start, start + std::min(region_lbas, total_lbas - start)};
}

} // namespace homeblocks::craft_snapshot
