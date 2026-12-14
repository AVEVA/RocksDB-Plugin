// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 AVEVA

#include "AVEVA/RocksDB/Plugin/Core/CacheLibEntry.hpp"

#include <cstring>

namespace AVEVA::RocksDB::Plugin::Core {
rocksdb::Status ParseEntry(const std::uint8_t* data, size_t size, EntryHeader& header, rocksdb::Slice& payload) {
    if (size < sizeof(EntryHeader)) {
        return rocksdb::Status::Corruption("CacheLibSecondaryCache: block entry too small");
    }
    std::memcpy(&header, data, sizeof(EntryHeader));
    if (header.tier > static_cast<std::uint8_t>(rocksdb::CacheTier::kNonVolatileBlockTier)) {
        return rocksdb::Status::Corruption("CacheLibSecondaryCache: invalid cache tier in entry header");
    }
    payload = rocksdb::Slice(reinterpret_cast<const char*>(data) + sizeof(EntryHeader), size - sizeof(EntryHeader));
    return rocksdb::Status::OK();
}

PendingEntry::PendingEntry(const rocksdb::Slice& key, size_t payloadSize, rocksdb::CompressionType type,
                           rocksdb::CacheTier source)
    : m_buffer(std::make_unique_for_overwrite<char[]>(EncodedSize(key.size(), payloadSize))), m_keySize(key.size()),
      m_payloadSize(payloadSize) {
    std::memcpy(m_buffer.get(), key.data(), key.size());
    const EntryHeader header{static_cast<std::uint8_t>(type), static_cast<std::uint8_t>(source)};
    std::memcpy(m_buffer.get() + m_keySize, &header, sizeof(EntryHeader));
}
} // namespace AVEVA::RocksDB::Plugin::Core
