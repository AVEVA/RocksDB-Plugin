// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 AVEVA

#include "AVEVA/RocksDB/Plugin/Core/CacheLibSecondaryCache.hpp"
#include "AVEVA/RocksDB/Plugin/Core/CacheLibEntry.hpp"

#include <rocksdb/advanced_options.h>
#include <rocksdb/slice.h>

#include <cachelib/allocator/nvmcache/NavyConfig.h>
#include <cachelib/allocator/nvmcache/NavySetup.h>
#include <cachelib/navy/AbstractCache.h>
#include <cachelib/navy/common/Buffer.h>
#include <cachelib/navy/common/Hash.h>
#include <cachelib/navy/common/Types.h>

#include <folly/logging/LogLevel.h>
#include <folly/logging/LoggerDB.h>
#include <folly/synchronization/Baton.h>

#include <boost/log/trivial.hpp>

#include <atomic>
#include <cstring>
#include <filesystem>
#include <format>
#include <memory>
#include <mutex>
#include <new>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

namespace AVEVA::RocksDB::Plugin::Core {
namespace {
namespace navy = facebook::cachelib::navy;
using namespace boost::log::trivial;

// Navy's default maximum key size.
constexpr size_t kMaxKeySize = 255;

rocksdb::Status CurrentExceptionToStatus() noexcept {
    try {
        throw;
    } catch (const std::bad_alloc&) {
        return rocksdb::Status::MemoryLimit("out of memory");
    } catch (const std::exception& e) {
        return rocksdb::Status::Aborted(e.what());
    } catch (...) {
        return rocksdb::Status::Aborted("unknown exception in CacheLibSecondaryCache");
    }
}

using Logger = SecondaryCacheOptions::Logger;

// Logging must never turn a degraded cache into a process abort: the callers are noexcept.
void LogNoThrow(const std::shared_ptr<Logger>& logger, severity_level level, const std::string& message) noexcept {
    try {
        if (logger) {
            BOOST_LOG_SEV(*logger, level) << "CacheLibSecondaryCache: " << message;
        }
    } catch (...) {
    }
}

// Literals only, so naming a status in a log line can never allocate (or throw).
constexpr const char* StatusName(navy::Status status) noexcept {
    switch (status) {
    case navy::Status::Ok:
        return "Ok";
    case navy::Status::NotFound:
        return "NotFound";
    case navy::Status::Rejected:
        return "Rejected";
    case navy::Status::Retry:
        return "Retry";
    case navy::Status::DeviceError:
        return "DeviceError";
    case navy::Status::BadState:
        return "BadState";
    case navy::Status::ChecksumError:
        return "ChecksumError";
    }
    return "Unknown";
}

// NotFound is the normal miss; anything else means the device or Navy itself failed, which must be visible.
void LogIfNavyOpFailed(const std::shared_ptr<Logger>& logger, const char* operation, navy::Status status) noexcept {
    if (status == navy::Status::Ok || status == navy::Status::NotFound || status == navy::Status::Rejected) {
        return;
    }
    try {
        BOOST_LOG_SEV(*logger, warning) << "CacheLibSecondaryCache: " << operation << " failed with Navy status "
                                        << StatusName(status);
    } catch (...) {
    }
}

facebook::cachelib::HashedKey ToHashedKey(const rocksdb::Slice& key) { return navy::makeHK(key.data(), key.size()); }

// Decodes the entry header and reconstructs the object through the helper.
struct CreatedObject {
    rocksdb::Cache::ObjectPtr value = nullptr;
    // In-memory size of the rebuilt object, which RocksDB charges to the primary cache; not the serialized size.
    size_t objectSize = 0;
};

rocksdb::Status CreateObject(navy::BufferView entry, const rocksdb::Cache::CacheItemHelper* helper,
                             rocksdb::Cache::CreateContext* createContext, CreatedObject& out) {
    EntryHeader header{};
    rocksdb::Slice payload;
    auto status = ParseEntry(entry.data(), entry.size(), header, payload);
    if (!status.ok()) {
        return status;
    }
    return helper->create_cb(payload, static_cast<rocksdb::CompressionType>(header.compression),
                             static_cast<rocksdb::CacheTier>(header.tier), createContext, nullptr, &out.value,
                             &out.objectSize);
}

// State shared between an asynchronous lookup and the Navy callback. The key
// must stay alive until the callback runs because Navy only keeps a view of it.
struct AsyncLookupState {
    std::string key;
    folly::Baton<> done;
    navy::Status status = navy::Status::NotFound;
    navy::Buffer value;
    std::shared_ptr<Logger> logger;
};

// The handle keeps a raw pointer to the Navy cache for RemoveAsync, so it must not outlive the
// CacheLibSecondaryCache that created it. RocksDB guarantees this by destroying handles before the cache.
class CacheLibResultHandle final : public rocksdb::SecondaryCacheResultHandle {
  public:
    // Ready handle (synchronous lookup).
    CacheLibResultHandle(rocksdb::Cache::ObjectPtr value, size_t objectSize)
        : m_ready(true), m_value(value), m_objectSize(objectSize) {}

    // Pending handle (asynchronous lookup).
    CacheLibResultHandle(std::shared_ptr<AsyncLookupState> state, const rocksdb::Cache::CacheItemHelper* helper,
                         rocksdb::Cache::CreateContext* createContext, navy::AbstractCache* navy)
        : m_state(std::move(state)), m_helper(helper), m_createContext(createContext), m_navy(navy) {}

    ~CacheLibResultHandle() override = default;
    CacheLibResultHandle(const CacheLibResultHandle&) = delete;
    CacheLibResultHandle& operator=(const CacheLibResultHandle&) = delete;
    CacheLibResultHandle(CacheLibResultHandle&&) = delete;
    CacheLibResultHandle& operator=(CacheLibResultHandle&&) = delete;

    bool IsReady() noexcept override {
        if (!m_ready && m_state->done.ready()) {
            Complete();
        }
        return m_ready;
    }

    void Wait() noexcept override {
        if (!m_ready) {
            m_state->done.wait();
            Complete();
        }
    }

    rocksdb::Cache::ObjectPtr Value() noexcept override { return m_value; }

    size_t Size() noexcept override { return m_objectSize; }

  private:
    // Runs create_cb on the waiting (RocksDB) thread rather than on a Navy
    // fiber, whose small stack is not sized for block construction.
    void Complete() noexcept {
        m_ready = true;
        if (m_state->status != navy::Status::Ok) {
            LogIfNavyOpFailed(m_state->logger, "lookup", m_state->status);
            m_state.reset();
            return;
        }
        CreatedObject created;
        rocksdb::Status s;
        try {
            s = CreateObject(m_state->value.view(), m_helper, m_createContext, created);
        } catch (...) {
            s = CurrentExceptionToStatus();
        }
        if (s.ok()) {
            m_value = created.value;
            m_objectSize = created.objectSize;
        } else {
            LogNoThrow(m_state->logger, warning, "dropping entry that failed to deserialize: " + s.ToString());
            RemoveAsync();
        }
        m_state->value = navy::Buffer{};
        m_state.reset();
    }

    void RemoveAsync() noexcept {
        try {
            auto state = m_state;
            const auto hk = navy::makeHK(state->key.data(), state->key.size());
            m_navy->removeAsync(hk, [state](navy::Status status, facebook::cachelib::HashedKey) {
                LogIfNavyOpFailed(state->logger, "remove", status);
            });
        } catch (...) {
        }
    }

    bool m_ready = false;
    rocksdb::Cache::ObjectPtr m_value = nullptr;
    size_t m_objectSize = 0;
    std::shared_ptr<AsyncLookupState> m_state;
    const rocksdb::Cache::CacheItemHelper* m_helper = nullptr;
    rocksdb::Cache::CreateContext* m_createContext = nullptr;
    navy::AbstractCache* m_navy = nullptr;
};

folly::LogLevel ParseLogLevel(const std::string& level) {
    try {
        return folly::stringToLogLevel(level);
    } catch (const std::exception&) {
        throw std::invalid_argument(std::format("CacheLibSecondaryCache: invalid cachelibLogLevel '{}'", level));
    }
}

void Validate(const SecondaryCacheOptions& options) {
    const auto& o = options.cachelib;
    if (!options.logger) {
        throw std::invalid_argument("CacheLibSecondaryCache: logger cannot be null");
    }
    if (options.cacheDir.empty()) {
        throw std::invalid_argument("CacheLibSecondaryCache: cacheDir cannot be empty");
    }
    if (o.fileName.empty() || std::filesystem::path(o.fileName).has_parent_path()) {
        throw std::invalid_argument("CacheLibSecondaryCache: fileName must be a plain file name");
    }
    if (o.regionSizeBytes == 0 || o.blockSize == 0 || o.regionSizeBytes % o.blockSize != 0) {
        throw std::invalid_argument("CacheLibSecondaryCache: regionSizeBytes must be a non-zero multiple of blockSize");
    }
    if (o.cleanRegions == 0) {
        throw std::invalid_argument("CacheLibSecondaryCache: cleanRegions must be at least 1");
    }
    // BlockCache needs the clean regions plus in-flight buffers plus room to evict.
    const uint64_t minCapacity = static_cast<uint64_t>(o.regionSizeBytes) * (2ULL * o.cleanRegions + 2);
    if (options.capacity < minCapacity) {
        throw std::invalid_argument(std::format("CacheLibSecondaryCache: capacity must be at least {} bytes for the "
                                                "configured regionSizeBytes/cleanRegions",
                                                minCapacity));
    }
    if (o.readerThreads == 0 || o.writerThreads == 0) {
        throw std::invalid_argument("CacheLibSecondaryCache: readerThreads and writerThreads must be non-zero");
    }
    if (o.maxParcelMemoryMB == 0) {
        throw std::invalid_argument("CacheLibSecondaryCache: maxParcelMemoryMB must be non-zero");
    }
    if (o.requestOrderingShardsPower == 0 || o.requestOrderingShardsPower > 20) {
        throw std::invalid_argument("CacheLibSecondaryCache: requestOrderingShardsPower must be between 1 and 20");
    }
    (void)ParseLogLevel(o.cachelibLogLevel);
}

navy::NavyConfig MakeNavyConfig(const SecondaryCacheOptions& options, const std::string& filePath) {
    const auto& o = options.cachelib;
    navy::NavyConfig config;
    config.setSimpleFile(filePath, options.capacity, /*truncateFile*/ true);
    config.setBlockSize(o.blockSize);
    config.setMaxParcelMemoryMB(o.maxParcelMemoryMB);
    config.setReaderAndWriterThreads(o.readerThreads, o.writerThreads);
    config.setNavyReqOrderingShards(o.requestOrderingShardsPower);
    if (o.admissionWriteRateBytesPerSec) {
        config.enableDynamicRandomAdmPolicy().setAdmWriteRate(*o.admissionWriteRateBytesPerSec);
    }

    auto& blockCache = config.blockCache();
    blockCache.setRegionSize(o.regionSizeBytes);
    blockCache.setCleanRegions(o.cleanRegions);
    blockCache.setDataChecksum(o.dataChecksum);
    if (o.evictionPolicy == CacheLibSecondaryCacheOptions::EvictionPolicy::Fifo) {
        blockCache.enableFifo();
    }
    return config;
}

std::string Describe(const navy::NavyConfig& config) {
    std::ostringstream out;
    for (const auto& [name, value] : config.serialize()) {
        out << "    " << name << ": " << value << "\n";
    }
    return out.str();
}
} // namespace

class CacheLibSecondaryCache::Impl {
  public:
    explicit Impl(const SecondaryCacheOptions& options) : m_logger(options.logger) {
        Validate(options);
        const auto& o = options.cachelib;

        // folly's logger registry is process-global, so this affects every CacheLib user in the process,
        // and the most recently constructed cache wins.
        folly::LoggerDB::get().setLevel("cachelib", ParseLogLevel(o.cachelibLogLevel));

        std::filesystem::create_directories(options.cacheDir);
        const auto filePath = (options.cacheDir / o.fileName).string();
        // Contents never survive a restart, so start from an empty file.
        std::error_code ec;
        std::filesystem::remove(filePath, ec);

        Open(MakeNavyConfig(options, filePath));

        m_maxEntrySize = o.regionSizeBytes;
        BOOST_LOG_SEV(*m_logger, info) << "CacheLibSecondaryCache: initialized file='" << filePath
                                       << "', capacity=" << options.capacity
                                       << " bytes, usable=" << m_navy->getUsableSize()
                                       << " bytes, request_ordering_shards_power=" << o.requestOrderingShardsPower;
    }

    ~Impl() {
        if (m_navy) {
            Drain();
        }
    }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    Impl(Impl&&) = delete;
    Impl& operator=(Impl&&) = delete;

    rocksdb::Status Insert(const rocksdb::Slice& key, rocksdb::Cache::ObjectPtr obj,
                           const rocksdb::Cache::CacheItemHelper* helper) noexcept {
        try {
            if (!helper || !helper->IsSecondaryCacheCompatible()) {
                return rocksdb::Status::OK();
            }
            const size_t dataSize = helper->size_cb(obj);
            if (dataSize == 0 || !Admissible(key, dataSize)) {
                return rocksdb::Status::OK();
            }
            PendingEntry entry(key, dataSize, rocksdb::kNoCompression, rocksdb::CacheTier::kVolatileTier);
            auto s = helper->saveto_cb(obj, 0, dataSize, entry.Payload().data());
            if (!s.ok()) {
                return s;
            }
            Schedule(std::move(entry));
            return rocksdb::Status::OK();
        } catch (...) {
            return CurrentExceptionToStatus();
        }
    }

    rocksdb::Status InsertSaved(const rocksdb::Slice& key, const rocksdb::Slice& saved, rocksdb::CompressionType type,
                                rocksdb::CacheTier source) noexcept {
        try {
            if (saved.empty() || !Admissible(key, saved.size())) {
                return rocksdb::Status::OK();
            }
            PendingEntry entry(key, saved.size(), type, source);
            std::memcpy(entry.Payload().data(), saved.data(), saved.size());
            Schedule(std::move(entry));
            return rocksdb::Status::OK();
        } catch (...) {
            return CurrentExceptionToStatus();
        }
    }

    std::unique_ptr<rocksdb::SecondaryCacheResultHandle> Lookup(const rocksdb::Slice& key,
                                                                const rocksdb::Cache::CacheItemHelper* helper,
                                                                rocksdb::Cache::CreateContext* createContext, bool wait,
                                                                bool& keptInSecCache) noexcept {
        // Reports whether the entry is still in this cache after the lookup. It stays false on a miss and is
        // set to true on a synchronous hit, because hits never remove the entry. An asynchronous lookup sets it
        // up front, before the outcome is known. That is harmless: RocksDB only reads it for a non-null result.
        // It lets RocksDB skip re-inserting the block when the primary cache evicts it again.
        keptInSecCache = false;
        try {
            if (!helper || !helper->IsSecondaryCacheCompatible() || key.size() > kMaxKeySize) {
                return nullptr;
            }
            if (!wait) {
                auto state = std::make_shared<AsyncLookupState>();
                state->key.assign(key.data(), key.size());
                state->logger = m_logger;
                auto handle = std::make_unique<CacheLibResultHandle>(state, helper, createContext, m_navy.get());
                m_navy->lookupAsync(navy::makeHK(state->key.data(), state->key.size()),
                                    [state](navy::Status status, facebook::cachelib::HashedKey, navy::Buffer value) {
                                        state->status = status;
                                        state->value = std::move(value);
                                        state->done.post();
                                    });
                keptInSecCache = true;
                return handle;
            }

            const auto hk = ToHashedKey(key);
            navy::Buffer value;
            const auto status = m_navy->lookup(hk, value);
            if (status != navy::Status::Ok) {
                LogIfNavyOpFailed(m_logger, "lookup", status);
                return nullptr;
            }
            CreatedObject created;
            auto s = CreateObject(value.view(), helper, createContext, created);
            if (!s.ok()) {
                LogNoThrow(m_logger, warning, "dropping entry that failed to deserialize: " + s.ToString());
                m_navy->remove(hk);
                return nullptr;
            }
            keptInSecCache = true;
            return std::make_unique<CacheLibResultHandle>(created.value, created.objectSize);
        } catch (...) {
            LogNoThrow(m_logger, error, "lookup failed: " + CurrentExceptionToStatus().ToString());
            return nullptr;
        }
    }

    void Erase(const rocksdb::Slice& key) noexcept {
        try {
            if (key.size() <= kMaxKeySize) {
                m_navy->remove(ToHashedKey(key));
            }
        } catch (...) {
            LogNoThrow(m_logger, error, "erase failed: " + CurrentExceptionToStatus().ToString());
        }
    }

    size_t GetCapacity() const noexcept { return m_navy->getUsableSize(); }

    void VisitCounters(const std::function<void(std::string_view, double)>& visitor) const {
        m_navy->getCounters(navy::CounterVisitor{[&visitor](folly::StringPiece name, double value) {
            visitor(std::string_view(name.data(), name.size()), value);
        }});
    }

    void Drain() noexcept {
        try {
            m_navy->drain();
        } catch (...) {
            LogNoThrow(m_logger, error, "drain failed: " + CurrentExceptionToStatus().ToString());
        }
    }

    const std::string& PrintableOptions() const noexcept { return m_printable; }

  private:
    void Open(const navy::NavyConfig& config) {
        m_navy = facebook::cachelib::createNavyCache(config, {}, {}, /*truncate*/ true, nullptr,
                                                     /*itemDestructorEnabled*/ false);
        m_printable = Describe(config);
    }

    bool Admissible(const rocksdb::Slice& key, size_t dataSize) {
        if (key.size() > kMaxKeySize || PendingEntry::EncodedSize(key.size(), dataSize) > m_maxEntrySize) {
            return false;
        }
        // The primary evicts blocks that were promoted from this cache; they
        // are still here, so skip the SSD write.
        return !m_navy->couldExist(ToHashedKey(key));
    }

    // Queues the write. Navy keeps views of the key and value, so the buffer
    // is owned by the completion callback. Rejections (admission policy,
    // parcel memory limit) silently drop the entry.
    void Schedule(PendingEntry entry) {
        const auto key = entry.Key();
        const auto value = entry.Value();
        const auto hk = navy::makeHK(key.data(), key.size());
        const navy::BufferView valueView(value.size(), reinterpret_cast<const uint8_t*>(value.data()));
        m_navy->insertAsync(hk, valueView,
                            [buffer = std::move(entry).Release(),
                             logger = m_logger](navy::Status status, facebook::cachelib::HashedKey) mutable {
                                LogIfNavyOpFailed(logger, "insert", status);
                                buffer.reset();
                            });
    }

    std::shared_ptr<SecondaryCacheOptions::Logger> m_logger;
    std::unique_ptr<navy::AbstractCache> m_navy;
    size_t m_maxEntrySize = 0;
    std::string m_printable;
};

CacheLibSecondaryCache::CacheLibSecondaryCache(const SecondaryCacheOptions& options)
    : m_impl(std::make_unique<Impl>(options)) {}

CacheLibSecondaryCache::~CacheLibSecondaryCache() = default;

const char* CacheLibSecondaryCache::Name() const noexcept { return "CacheLibSecondaryCache"; }

rocksdb::Status CacheLibSecondaryCache::Insert(const rocksdb::Slice& key, rocksdb::Cache::ObjectPtr obj,
                                               const rocksdb::Cache::CacheItemHelper* helper,
                                               bool /*forceInsert*/) noexcept {
    return m_impl->Insert(key, obj, helper);
}

rocksdb::Status CacheLibSecondaryCache::InsertSaved(const rocksdb::Slice& key, const rocksdb::Slice& saved,
                                                    rocksdb::CompressionType type, rocksdb::CacheTier source) noexcept {
    return m_impl->InsertSaved(key, saved, type, source);
}

std::unique_ptr<rocksdb::SecondaryCacheResultHandle>
CacheLibSecondaryCache::Lookup(const rocksdb::Slice& key, const rocksdb::Cache::CacheItemHelper* helper,
                               rocksdb::Cache::CreateContext* create_context, bool wait, bool /*advise_erase*/,
                               rocksdb::Statistics* /*stats*/, bool& kept_in_sec_cache) noexcept {
    return m_impl->Lookup(key, helper, create_context, wait, kept_in_sec_cache);
}

void CacheLibSecondaryCache::Erase(const rocksdb::Slice& key) noexcept { m_impl->Erase(key); }

void CacheLibSecondaryCache::WaitAll(std::vector<rocksdb::SecondaryCacheResultHandle*> handles) noexcept {
    for (auto* handle : handles) {
        if (handle) {
            handle->Wait();
        }
    }
}

rocksdb::Status CacheLibSecondaryCache::SetCapacity(size_t /*capacity*/) noexcept {
    return rocksdb::Status::NotSupported("CacheLibSecondaryCache: capacity is fixed at construction");
}

rocksdb::Status CacheLibSecondaryCache::GetCapacity(size_t& capacity) noexcept {
    capacity = m_impl->GetCapacity();
    return rocksdb::Status::OK();
}

rocksdb::Status CacheLibSecondaryCache::Deflate(size_t /*decrease*/) noexcept {
    return rocksdb::Status::NotSupported("CacheLibSecondaryCache: capacity is fixed at construction");
}

rocksdb::Status CacheLibSecondaryCache::Inflate(size_t /*increase*/) noexcept {
    return rocksdb::Status::NotSupported("CacheLibSecondaryCache: capacity is fixed at construction");
}

std::string CacheLibSecondaryCache::GetPrintableOptions() const { return m_impl->PrintableOptions(); }

void CacheLibSecondaryCache::VisitCounters(
    const std::function<void(std::string_view name, double value)>& visitor) const {
    m_impl->VisitCounters(visitor);
}

void CacheLibSecondaryCache::Drain() noexcept { m_impl->Drain(); }
} // namespace AVEVA::RocksDB::Plugin::Core
