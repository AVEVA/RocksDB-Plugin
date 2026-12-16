// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2025 AVEVA

#pragma once
#include <stdexcept>
#include <string>
namespace AVEVA::RocksDB::Plugin::Azure::Impl
{
    /// <summary>
    /// Thrown once a lock lease could not be kept alive. Exclusive access to the database can no longer be
    /// guaranteed, so the filesystem refuses all further work and must be recreated (i.e. the database reopened).
    /// </summary>
    class LeaseLostException final : public std::runtime_error
    {
    public:
        explicit LeaseLostException(const std::string& what) : std::runtime_error(what) {}
    };
}
