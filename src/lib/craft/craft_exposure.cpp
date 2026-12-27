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
#include "craft_exposure.hpp"

#include <cstring>
#include <string_view>

namespace homeblocks {

namespace {
// Version 2 appends the member ids; a state without any is written as version 1, which an older reader decodes.
constexpr uint8_t k_image_version = 1;
constexpr uint8_t k_image_version_member_ids = 2;

// The image: this header, the client's name and address, then n_endpoints × (EndpointRecord, host, username,
// password); version 2 then a uint32_t count × (MemberIdRecord, id).
#pragma pack(push, 1)
struct ImageHeader {
    uint8_t version;
    uint64_t epoch;
    uint16_t name_len;
    uint16_t addr_len;
    uint32_t n_endpoints;
};
struct EndpointRecord {
    uint8_t member[sizeof(peer_id_t)];
    uint16_t port;
    uint16_t host_len;
    uint16_t username_len;
    uint16_t password_len;
};
#pragma pack(pop)

class Writer {
public:
    template < typename T >
    void put(T const& v) {
        auto const* p = reinterpret_cast< uint8_t const* >(&v);
        buf_.insert(buf_.end(), p, p + sizeof(v));
    }
    void put(std::string_view s) { buf_.insert(buf_.end(), s.begin(), s.end()); }
    std::vector< uint8_t > take() { return std::move(buf_); }

private:
    std::vector< uint8_t > buf_;
};

class Reader {
public:
    Reader(uint8_t const* buf, size_t len) : pos_{buf}, end_{buf + len} {}
    template < typename T >
    bool get(T& v) {
        if (static_cast< size_t >(end_ - pos_) < sizeof(v)) { return false; }
        std::memcpy(&v, pos_, sizeof(v));
        pos_ += sizeof(v);
        return true;
    }
    bool get(std::string& s, size_t len) {
        if (static_cast< size_t >(end_ - pos_) < len) { return false; }
        s.assign(reinterpret_cast< char const* >(pos_), len);
        pos_ += len;
        return true;
    }
    bool done() const { return pos_ == end_; }

private:
    uint8_t const* pos_;
    uint8_t const* end_;
};
} // namespace

std::vector< uint8_t > encode_exposure_state(exposure_state const& s) {
    Writer w;
    w.put(ImageHeader{.version = s.member_ids.empty() ? k_image_version : k_image_version_member_ids,
                      .epoch = s.epoch,
                      .name_len = static_cast< uint16_t >(s.client.name.size()),
                      .addr_len = static_cast< uint16_t >(s.client.addr.size()),
                      .n_endpoints = static_cast< uint32_t >(s.endpoints.size())});
    w.put(std::string_view{s.client.name});
    w.put(std::string_view{s.client.addr});
    for (auto const& [member, ep] : s.endpoints) {
        EndpointRecord r{.member = {},
                         .port = ep.port,
                         .host_len = static_cast< uint16_t >(ep.host.size()),
                         .username_len = static_cast< uint16_t >(ep.username.size()),
                         .password_len = static_cast< uint16_t >(ep.password.size())};
        std::memcpy(r.member, &member, sizeof(r.member));
        w.put(r);
        w.put(std::string_view{ep.host});
        w.put(std::string_view{ep.username});
        w.put(std::string_view{ep.password});
    }
    if (!s.member_ids.empty()) {
        w.put(static_cast< uint32_t >(s.member_ids.size()));
        for (auto const& [member, id] : s.member_ids) {
            MemberIdRecord r{.member = {}, .id_len = static_cast< uint16_t >(id.size())};
            std::memcpy(r.member, &member, sizeof(r.member));
            w.put(r);
            w.put(std::string_view{id});
        }
    }
    return w.take();
}

std::optional< exposure_state > decode_exposure_state(uint8_t const* buf, size_t len) {
    Reader r{buf, len};
    ImageHeader h;
    if (!r.get(h) || (h.version != k_image_version && h.version != k_image_version_member_ids)) { return std::nullopt; }
    exposure_state s;
    s.epoch = h.epoch;
    if (!r.get(s.client.name, h.name_len) || !r.get(s.client.addr, h.addr_len)) { return std::nullopt; }
    for (uint32_t i = 0; i < h.n_endpoints; ++i) {
        EndpointRecord e;
        exposure_endpoint ep;
        if (!r.get(e) || !r.get(ep.host, e.host_len) || !r.get(ep.username, e.username_len) ||
            !r.get(ep.password, e.password_len) || ep.host.empty()) {
            return std::nullopt;
        }
        ep.port = e.port;
        peer_id_t member;
        std::memcpy(&member, e.member, sizeof(member));
        s.endpoints.emplace_hint(s.endpoints.end(), member, std::move(ep));
    }
    if (h.version == k_image_version_member_ids) {
        uint32_t n_ids;
        if (!r.get(n_ids) || n_ids == 0) { return std::nullopt; }
        for (uint32_t i = 0; i < n_ids; ++i) {
            MemberIdRecord m;
            std::string id;
            if (!r.get(m) || !r.get(id, m.id_len) || id.empty()) { return std::nullopt; }
            peer_id_t member;
            std::memcpy(&member, m.member, sizeof(member));
            s.member_ids.emplace_hint(s.member_ids.end(), member, std::move(id));
        }
    }
    if (!r.done()) { return std::nullopt; }
    if (s.exposed() ? s.client.name.empty() : !(s.client == exposure_client{}) || !s.endpoints.empty()) {
        return std::nullopt;
    }
    return s;
}

std::optional< ExposureEntry > parse_exposure_entry(CraftEntryType type, sisl::blob const& key) {
    switch (type) {
    case CraftEntryType::AddExposure:
        if (auto c = parse_add_exposure(key)) { return ExposureEntry{std::move(*c)}; }
        break;
    case CraftEntryType::AddEndpoint:
        if (auto e = parse_add_endpoint(key)) { return ExposureEntry{std::move(*e)}; }
        break;
    case CraftEntryType::RemExposure:
        if (auto n = parse_rem_exposure(key)) { return ExposureEntry{RemExposureEntry{std::move(*n)}}; }
        break;
    case CraftEntryType::SetMemberIds:
        if (auto ids = parse_set_member_ids(key)) {
            return ExposureEntry{
                SetMemberIdsEntry{{std::make_move_iterator(ids->begin()), std::make_move_iterator(ids->end())}}};
        }
        break;
    default:
        break;
    }
    return std::nullopt;
}

namespace {
void reset_keeping_member_ids(exposure_state& s) {
    auto ids = std::move(s.member_ids);
    s = exposure_state{};
    s.member_ids = std::move(ids);
}
} // namespace

ExposureApplied apply_exposure_entry(exposure_state& s, int64_t lsn, ExposureEntry const& e) {
    struct Visitor {
        exposure_state& s;
        int64_t lsn;

        ExposureApplied operator()(exposure_client const& c) const {
            if (s.exposed() && s.client == c) { return {.changed = false, .reconcile = true}; }
            reset_keeping_member_ids(s);
            s.epoch = static_cast< uint64_t >(lsn);
            s.client = c;
            return {.changed = true, .reconcile = true};
        }
        ExposureApplied operator()(AddEndpointEntry const& e) const {
            if (!s.exposed() || e.epoch != s.epoch) { return {}; }
            auto const [it, added] = s.endpoints.try_emplace(e.member, e.endpoint);
            if (!added) {
                if (it->second == e.endpoint) { return {}; }
                // The member's first credential of the epoch may be handed out already: only its address moves.
                if (it->second.username != e.endpoint.username || it->second.password != e.endpoint.password) {
                    return {};
                }
                it->second = e.endpoint;
            }
            return {.changed = true};
        }
        ExposureApplied operator()(RemExposureEntry const& r) const {
            if (!s.exposed() || (!r.client_name.empty() && r.client_name != s.client.name)) { return {}; }
            reset_keeping_member_ids(s);
            return {.changed = true};
        }
        ExposureApplied operator()(SetMemberIdsEntry const& e) const {
            bool changed = false;
            for (auto const& [member, id] : e.ids) {
                auto& cur = s.member_ids[member];
                if (cur != id) {
                    cur = id;
                    changed = true;
                }
            }
            return {.changed = changed};
        }
    };
    return std::visit(Visitor{s, lsn}, e);
}

std::optional< exposure_endpoint > endpoint_to_publish(exposure_state const& s, peer_id_t const& me,
                                                       std::optional< std::pair< std::string, uint16_t > > const& local,
                                                       credential_fn const& mint) {
    if (!s.exposed() || !local || local->first.empty()) { return std::nullopt; }
    exposure_endpoint ep{.host = local->first, .port = local->second, .username = {}, .password = {}};
    if (auto const it = s.endpoints.find(me); it != s.endpoints.end()) {
        if (it->second.host == ep.host && it->second.port == ep.port) { return std::nullopt; }
        ep.username = it->second.username;
        ep.password = it->second.password;
        return ep;
    }
    auto cred = mint();
    if (!cred) { return std::nullopt; }
    ep.username = std::move(cred->first);
    ep.password = std::move(cred->second);
    return ep;
}

bool ExposureReconciler::trigger(volume_id_t const& id) {
    std::lock_guard lk{mu_};
    auto const [it, added] = rerun_.try_emplace(id, false);
    if (!added) { it->second = true; }
    return added;
}

sisl::async::task< bool > ExposureReconciler::run_once(volume_id_t id) {
    try {
        co_await run_(id);
    } catch (...) {
        std::lock_guard lk{mu_};
        rerun_.erase(id);
        throw;
    }
    std::lock_guard lk{mu_};
    auto const it = rerun_.find(id);
    if (!it->second) {
        rerun_.erase(it);
        co_return false;
    }
    it->second = false;
    co_return true;
}

} // namespace homeblocks
