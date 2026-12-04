// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 AVEVA

#pragma once

#include <rocksdb/advanced_options.h>
#include <rocksdb/compression_type.h>
#include <rocksdb/slice.h>
#include <rocksdb/status.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

namespace AVEVA::RocksDB::Plugin::Core {
struct EntryHeader {
    std::uint8_t compression;
    std::uint8_t tier;
};

// EntryHeader is stored on disk; changing invalidates existing entries
static_assert(sizeof(EntryHeader) == 2 && std::is_trivially_copyable_v<EntryHeader>);

/// <summary>
/// Splits the value of a block read back from Navy into its header [compression][tier] and payload (block bytes).
/// </summary>
rocksdb::Status ParseEntry(const std::uint8_t* data, size_t size, EntryHeader& header, rocksdb::Slice& payload);

/// <summary>
/// Block entry being prepared for an async Navy insert.
/// </summary>
/// <remarks>
/// Each entry is a kv pair where the value is [EntryHeader][block bytes].
/// </remarks>
class PendingEntry {
  public:
    /// <summary>Allocates the buffer and writes the key and header. The payload is left uninitialized.</summary>
    PendingEntry(const rocksdb::Slice& key, size_t payloadSize, rocksdb::CompressionType type,
                 rocksdb::CacheTier source);

    /// <summary>Total buffer size for a key and payload of these sizes: key + header + payload.</summary>
    static constexpr size_t EncodedSize(size_t keySize, size_t payloadSize) noexcept {
        return keySize + kHeaderSize + payloadSize;
    }

    /// <summary>Block bytes.</summary>
    std::span<char> Payload() noexcept { return {m_buffer.get() + m_keySize + kHeaderSize, m_payloadSize}; }

    rocksdb::Slice Key() const noexcept { return {m_buffer.get(), m_keySize}; }

    /// <summary>Header + payload</summary>
    rocksdb::Slice Value() const noexcept { return {m_buffer.get() + m_keySize, kHeaderSize + m_payloadSize}; }

    std::unique_ptr<char[]> Release() && noexcept { return std::move(m_buffer); }

  private:
    static constexpr size_t kHeaderSize = sizeof(EntryHeader);

    std::unique_ptr<char[]> m_buffer;
    size_t m_keySize;
    size_t m_payloadSize;
};
} // namespace AVEVA::RocksDB::Plugin::Core
