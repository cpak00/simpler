/*
 * Copyright (c) PyPTO Contributors.
 * This program is free software, you can redistribute it and/or modify it under the terms and conditions of
 * CANN Open Software License Agreement Version 2.0 (the "License").
 * Please refer to the License for details. You may not use this file except in compliance with the License.
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED,
 * INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY, OR FITNESS FOR A PARTICULAR PURPOSE.
 * See LICENSE in the root of the software repository for the full text of the License.
 * -----------------------------------------------------------------------------------------------------------
 */
#include "group_service.h"
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include <cerrno>
#include <cstring>
#include <climits>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <system_error>
namespace wse {
struct GroupService::Arrival {
    GroupMember member;
    uint64_t epoch;
};
struct GroupService::Slot {
    Key key, failed_key;
    uint64_t generation;
    uint32_t active, count, joined, ready, finished, expected, failed;
    char error[512];
};
struct GroupService::Header {
    uint64_t magic, session;
    uint32_t capacity, cores, devices;
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    Slot slots[WSE_GROUP_COUNT];
};
namespace {
constexpr uint64_t Magic = 0x5753454752500001ull;
timespec deadline() {
    timespec t{};
    clock_gettime(CLOCK_REALTIME, &t);
    t.tv_sec += 15;
    return t;
}
template <class T> const T *table(const WseGraphDescriptor &d, uint64_t offset, size_t count) {
    if (offset > d.descriptor_bytes || count > (d.descriptor_bytes - offset) / sizeof(T) || offset % alignof(T))
        throw std::invalid_argument("invalid WSE group descriptor table");
    return reinterpret_cast<const T *>(reinterpret_cast<const char *>(&d) + offset);
}
uint64_t now_ns() {
    timespec t{};
    clock_gettime(CLOCK_MONOTONIC, &t);
    return uint64_t(t.tv_sec) * 1000000000ull + t.tv_nsec;
}
}  // namespace
GroupService::GroupService(const std::string &directory, std::vector<int32_t> devices, uint32_t cores, uint32_t device)
    : cores_(cores), device_(device), devices_(std::move(devices)) {
    if (devices_.empty())
        devices_.push_back(device);
    std::sort(devices_.begin(), devices_.end());
    if (!cores || devices_.size() > 32 || std::adjacent_find(devices_.begin(), devices_.end()) != devices_.end())
        throw std::invalid_argument("invalid WSE group topology");
    (void)device_bit(device);
    capacity_ = devices_.size() * cores * PE_PER_CORE;
    bytes_ = sizeof(Header) + WSE_GROUP_COUNT * capacity_ * sizeof(Arrival);
    int fd = -1;
    try {
        if (!directory.empty()) {
            fd = open((directory + "/groups").c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
            if (fd < 0 || flock(fd, LOCK_EX))
                throw std::system_error(errno, std::generic_category(), "open WSE group storage");
            struct stat st {};
            if (fstat(fd, &st) || (st.st_size && uint64_t(st.st_size) != bytes_))
                throw std::runtime_error("incompatible WSE group storage");
            if (!st.st_size && ftruncate(fd, bytes_))
                throw std::system_error(errno, std::generic_category(), "size WSE groups");
        }
        mapping_ = mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_SHARED | (fd < 0 ? MAP_ANONYMOUS : 0), fd, 0);
        if (mapping_ == MAP_FAILED) {
            mapping_ = nullptr;
            throw std::system_error(errno, std::generic_category(), "map WSE groups");
        }
        header_ = static_cast<Header *>(mapping_);
        if (!header_->magic) {
            std::memset(mapping_, 0, bytes_);
            pthread_mutexattr_t ma;
            pthread_mutexattr_init(&ma);
            pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
#if defined(__linux__)
            pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
#endif
            const int mr = pthread_mutex_init(&header_->mutex, &ma);
            pthread_mutexattr_destroy(&ma);
            pthread_condattr_t ca;
            pthread_condattr_init(&ca);
            pthread_condattr_setpshared(&ca, PTHREAD_PROCESS_SHARED);
            const int cr = pthread_cond_init(&header_->changed, &ca);
            pthread_condattr_destroy(&ca);
            if (mr || cr)
                throw std::runtime_error("WSE process-shared group primitives are unavailable");
            header_->capacity = capacity_;
            header_->cores = cores;
            header_->devices = devices_.size();
            header_->session = now_ns() ^ uint64_t(getpid());
            header_->magic = Magic;
        }
        if (header_->magic != Magic || header_->capacity != capacity_ || header_->cores != cores_ ||
            header_->devices != devices_.size())
            throw std::invalid_argument("WSE group topology mismatch");
        if (fd >= 0) {
            flock(fd, LOCK_UN);
            close(fd);
        }
    } catch (...) {
        if (fd >= 0)
            close(fd);
        if (mapping_)
            munmap(mapping_, bytes_);
        throw;
    }
}
GroupService::~GroupService() {
    if (mapping_)
        munmap(mapping_, bytes_);
}
uint32_t GroupService::device_bit(uint32_t d) const {
    auto it = std::find(devices_.begin(), devices_.end(), int32_t(d));
    if (it == devices_.end())
        throw std::invalid_argument("WSE group member device is outside this Worker system");
    return uint32_t{1} << std::distance(devices_.begin(), it);
}
GroupService::Arrival *GroupService::arrivals(uint32_t id) const {
    return reinterpret_cast<Arrival *>(static_cast<char *>(mapping_) + sizeof(Header)) + id * capacity_;
}
void GroupService::lock() {
    const int rc = pthread_mutex_lock(&header_->mutex);
#if defined(__linux__)
    if (rc == EOWNERDEAD) {
        for (auto &slot : header_->slots)
            if (slot.active)
                fail(slot, "WSE group process died while owning the control mutex");
        pthread_mutex_consistent(&header_->mutex);
        wake();
        return;
    }
#endif
    if (rc)
        throw std::system_error(rc, std::generic_category(), "lock WSE groups");
}
void GroupService::unlock() noexcept { pthread_mutex_unlock(&header_->mutex); }
void GroupService::wake() noexcept { pthread_cond_broadcast(&header_->changed); }
void GroupService::fail(Slot &s, const std::string &reason) {
    if (!s.failed) {
        s.failed = 1;
        s.failed_key = s.key;
        std::snprintf(s.error, sizeof(s.error), "%s", reason.c_str());
        std::fprintf(stderr, "WSE group failure: %s\n", s.error);
    }
}
std::string GroupService::missing(uint32_t id, uint64_t epoch) const {
    const auto &s = header_->slots[id];
    std::ostringstream out;
    out << "group=" << id << " run=" << s.key.run << " task=" << s.key.task << " epoch=" << epoch << " missing=";
    for (uint32_t i = 0; i < s.count; ++i) {
        const auto &a = arrivals(id)[i];
        if ((!epoch && !(s.ready & device_bit(a.member.device_id))) || (epoch && a.epoch < epoch))
            out << "(device=" << a.member.device_id << ",core=" << a.member.core_id << ",pe=" << a.member.pe_id << ")";
    }
    return out.str();
}
void GroupService::wait(uint32_t id, uint64_t epoch, const timespec &end) {
    const int rc = pthread_cond_timedwait(&header_->changed, &header_->mutex, &end);
#if defined(__linux__)
    if (rc == EOWNERDEAD) {
        pthread_mutex_consistent(&header_->mutex);
        for (auto &slot : header_->slots)
            if (slot.active)
                fail(slot, "WSE group control owner died");
        wake();
        return;
    }
#endif
    if (rc == ETIMEDOUT) {
        fail(header_->slots[id], "WSE group timeout: " + missing(id, epoch));
        wake();
    } else if (rc)
        throw std::system_error(rc, std::generic_category(), "wait WSE groups");
}
std::unique_ptr<GroupRun> GroupService::prepare(const WseGraphDescriptor &d, const NativeRunDescriptor &native,
                                                const char *output) {
    if (!d.group_count)
        return {};
    auto run = std::unique_ptr<GroupRun>(new GroupRun(*this));
    uint64_t owner = 0;
    std::memcpy(&owner, native.provenance.owner_instance_id, sizeof(owner));
    run->key_ = {owner, native.run_id, owner ? native.provenance.task_slot : native.run_epoch};
    const auto *definitions = table<WseGroupPlan>(d, d.groups_offset, d.group_count);
    const auto *nodes = reinterpret_cast<const WseNodePlan *>(d.nodes_address);
    std::map<uint32_t, std::vector<std::pair<uint32_t, uint32_t>>> bound;
    uint32_t group_nodes = 0;
    for (uint64_t n = 0; n < d.graph.task_count; ++n) {
        const auto *blocks = table<WseBlockPlan>(d, nodes[n].block_plans_offset, nodes[n].block_plan_count);
        bool has_groups = false;
        for (uint32_t b = 0; b < nodes[n].block_plan_count; ++b)
            if (blocks[b].group_mask) {
                has_groups = true;
                for (uint32_t id = 0; id < WSE_GROUP_COUNT; ++id)
                    if (blocks[b].group_mask & (1u << id))
                        for (uint32_t p = 0; p < blocks[b].thread_num; ++p)
                            bound[id].push_back({blocks[b].core_id, blocks[b].thread_pes[p]});
            }
        if (has_groups && ++group_nodes > 1)
            throw std::invalid_argument(
                "WSE system groups require one resident collective kernel per device invocation");
    }
    for (uint32_t i = 0; i < d.group_count; ++i) {
        const auto &def = definitions[i];
        if (def.id >= WSE_GROUP_COUNT || !def.member_count || def.member_count > capacity_ ||
            run->groups_.count(def.id))
            throw std::invalid_argument("invalid WSE group ID or member count");
        const auto *members = table<GroupMember>(d, def.members_offset, def.member_count);
        bool local = false;
        for (uint32_t m = 0; m < def.member_count; ++m) {
            (void)device_bit(members[m].device_id);
            if (members[m].core_id >= cores_ || members[m].pe_id >= PE_PER_CORE)
                throw std::invalid_argument("invalid WSE group endpoint");
            if (members[m].device_id == device_) {
                local = true;
                const auto &list = bound[def.id];
                if (std::count(list.begin(), list.end(), std::make_pair(members[m].core_id, members[m].pe_id)) != 1)
                    throw std::invalid_argument(
                        "WSE group member must have exactly one concurrently resident kernel binding");
            }
        }
        if (local)
            run->groups_[def.id] = {members, members + def.member_count};
    }
    if (run->groups_.empty())
        return {};
    if (!owner && devices_.size() > 1)
        throw std::invalid_argument("cross-device WSE groups require a grouped Worker submission");
    if (output && *output) {
        std::filesystem::create_directories(output);
        run->trace_.open(std::filesystem::path(output) / "wse_groups.jsonl");
    }
    lock();
    try {
        for (const auto &[id, members] : run->groups_) {
            auto &s = header_->slots[id];
            if (s.active && !(s.key == run->key_))
                throw std::runtime_error("WSE group ID is occupied by another collective invocation");
            if (s.active &&
                (s.count != members.size() || std::memcmp(&arrivals(id)[0].member, &members[0], sizeof(GroupMember)))) {
                fail(s, "conflicting WSE group definitions");
                throw std::invalid_argument(s.error);
            }
            if (s.active)
                for (size_t m = 0; m < members.size(); ++m)
                    if (std::memcmp(&arrivals(id)[m].member, &members[m], sizeof(GroupMember))) {
                        fail(s, "conflicting ordered WSE group membership");
                        throw std::invalid_argument(s.error);
                    }
            if (!s.active && s.failed_key == run->key_)
                throw std::runtime_error("WSE collective already aborted");
        }
        for (const auto &[id, members] : run->groups_) {
            auto &s = header_->slots[id];
            if (!s.active) {
                const uint64_t generation = s.generation + 1;
                if (!generation)
                    throw std::overflow_error("WSE group generation exhausted");
                const auto failed_key = s.failed_key;
                s = {};
                s.failed_key = failed_key;
                s.key = run->key_;
                s.active = 1;
                s.generation = generation;
                s.count = members.size();
                for (size_t m = 0; m < members.size(); ++m) {
                    arrivals(id)[m] = {members[m], 0};
                    s.expected |= device_bit(members[m].device_id);
                }
            }
            if (s.joined & device_bit(device_))
                throw std::runtime_error("WSE group device has a conflicting live binding");
            s.joined |= device_bit(device_);
            run->generations_[id] = s.generation;
        }
        wake();
        unlock();
        return run;
    } catch (...) {
        wake();
        unlock();
        run->abort("WSE collective admission failed");
        throw;
    }
}
uint32_t GroupRun::size(uint32_t id) const {
    auto i = groups_.find(id);
    if (i == groups_.end())
        throw std::invalid_argument("unbound WSE group");
    return i->second.size();
}
GroupMember GroupRun::member(uint32_t id, uint32_t rank) const {
    if (rank >= size(id))
        throw std::out_of_range("WSE group rank");
    return groups_.at(id)[rank];
}
uint32_t GroupRun::rank(uint32_t id, uint32_t core, uint32_t pe) const {
    for (uint32_t r = 0; r < size(id); ++r) {
        const auto m = member(id, r);
        if (m.device_id == service_.device_ && m.core_id == core && m.pe_id == pe)
            return r;
    }
    throw std::invalid_argument("executing PE is not a WSE group member");
}
GroupPort GroupRun::port() {
    return {this,
            [](void *p, uint32_t id, uint32_t c, uint32_t pe) { return static_cast<GroupRun *>(p)->rank(id, c, pe); },
            [](void *p, uint32_t id) { return static_cast<GroupRun *>(p)->size(id); },
            [](void *p, uint32_t id, uint32_t r) { return static_cast<GroupRun *>(p)->member(id, r); },
            [](void *p, uint32_t id, uint32_t c, uint32_t pe) { static_cast<GroupRun *>(p)->sync(id, c, pe); },
            [](void *p, const char *why) { static_cast<GroupRun *>(p)->abort(why); }};
}
void GroupRun::prepared() {
    auto &s = service_;
    s.lock();
    for (const auto &[id, generation] : generations_) {
        auto &slot = s.header_->slots[id];
        if (slot.active && slot.generation == generation)
            slot.ready |= s.device_bit(s.device_);
    }
    prepared_ = true;
    s.wake();
    s.unlock();
}
void GroupRun::await_ready() {
    auto &s = service_;
    s.lock();
    try {
        const auto end = deadline();
        for (const auto &[id, generation] : generations_) {
            auto &slot = s.header_->slots[id];
            while (!slot.failed && slot.ready != slot.expected)
                s.wait(id, 0, end);
            if (slot.failed || !slot.active || slot.generation != generation)
                throw std::runtime_error(slot.error[0] ? slot.error : "stale WSE group invocation");
        }
        s.unlock();
    } catch (...) {
        s.unlock();
        throw;
    }
}
void GroupRun::trace(const char *phase, uint32_t id, uint64_t epoch, uint32_t r, const char *error) {
    std::lock_guard lock(trace_mutex_);
    if (!trace_.is_open())
        return;
    trace_ << "{\"phase\":\"" << phase << "\",\"session_id\":" << service_.header_->session
           << ",\"run_id\":" << key_.run << ",\"task_slot\":" << key_.task << ",\"group_id\":" << id
           << ",\"generation\":" << generations_.at(id) << ",\"member_count\":" << size(id) << ",\"epoch\":" << epoch
           << ",\"rank\":" << r << ",\"device_id\":" << service_.device_ << ",\"monotonic_ns\":" << now_ns();
    if (r < groups_.at(id).size()) {
        const auto m = member(id, r);
        trace_ << ",\"core_id\":" << m.core_id << ",\"pe_id\":" << m.pe_id;
    }
    if (error) {
        trace_ << ",\"failed\":true,\"error\":\"";
        for (const unsigned char *c = reinterpret_cast<const unsigned char *>(error); *c; ++c) {
            if (*c == '"' || *c == '\\')
                trace_ << '\\';
            trace_ << (*c < 32 ? ' ' : char(*c));
        }
        trace_ << '"';
    }
    trace_ << "}\n";
    trace_.flush();
}
void GroupRun::sync(uint32_t id, uint32_t core, uint32_t pe) {
    const auto r = rank(id, core, pe);
    auto &s = service_;
    s.lock();
    try {
        auto &slot = s.header_->slots[id];
        if (!slot.active || slot.generation != generations_.at(id) || slot.failed)
            throw std::runtime_error(slot.error[0] ? slot.error : "stale WSE group binding");
        auto *arrivals = s.arrivals(id);
        if (arrivals[r].epoch == UINT64_MAX)
            throw std::overflow_error("WSE group barrier epoch exhausted");
        const uint64_t epoch = ++arrivals[r].epoch;
        trace("arrive", id, epoch, r);
        s.wake();
        const auto end = deadline();
        auto ready = [&] {
            for (uint32_t m = 0; m < slot.count; ++m)
                if (arrivals[m].epoch < epoch) {
                    if (slot.finished & s.device_bit(arrivals[m].member.device_id)) {
                        s.fail(slot, "WSE group member exited before barrier: " + s.missing(id, epoch));
                        s.wake();
                    }
                    return false;
                }
            return true;
        };
        while (!slot.failed && !ready()) {
            if (slot.failed)
                break;
            s.wait(id, epoch, end);
        }
        if (slot.failed)
            throw std::runtime_error(slot.error);
        trace("release", id, epoch, r);
        s.unlock();
    } catch (...) {
        s.unlock();
        throw;
    }
}
void GroupRun::abort(const char *reason) noexcept {
    try {
        auto &s = service_;
        s.lock();
        for (const auto &[id, generation] : generations_) {
            auto &slot = s.header_->slots[id];
            if (slot.active && slot.generation == generation) {
                s.fail(slot, reason);
                trace("abort", id, 0, UINT32_MAX, reason);
            }
        }
        s.wake();
        s.unlock();
    } catch (...) {
    }
}
GroupRun::~GroupRun() {
    if (!prepared_)
        abort("WSE collective local preparation failed");
    try {
        auto &s = service_;
        s.lock();
        for (const auto &[id, generation] : generations_) {
            auto &slot = s.header_->slots[id];
            if (slot.active && slot.generation == generation) {
                slot.finished |= s.device_bit(s.device_);
                if (slot.finished == (slot.failed ? slot.joined : slot.expected))
                    slot.active = 0;
            }
        }
        s.wake();
        s.unlock();
    } catch (...) {
    }
}
}  // namespace wse
