// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2025 AVEVA

#include "AVEVA/RocksDB/Plugin/Azure/Impl/LockFileImpl.hpp"
#include "AVEVA/RocksDB/Plugin/Azure/Impl/Configuration.hpp"

#include <azure/storage/blobs.hpp>

#include <algorithm>
#include <cassert>
#include <optional>
#include <stdexcept>
#include <string>

using boost::log::trivial::severity_level;

namespace AVEVA::RocksDB::Plugin::Azure::Impl {
LockFileImpl::LockFileImpl(
    std::unique_ptr<::Azure::Storage::Blobs::PageBlobClient> file, std::chrono::seconds leaseLength,
    std::shared_ptr<boost::log::sources::severity_logger_mt<boost::log::trivial::severity_level>> logger,
    std::string fileName)
    : m_file(std::move(file)), m_lastRenewalTime(std::chrono::steady_clock::now()), m_leaseLength(leaseLength),
      m_logger(logger), m_fileName(std::move(fileName)) {
    if (m_logger == nullptr) {
        throw std::runtime_error("logger cannot be null.");
    }

    if (m_file == nullptr) {
        throw std::runtime_error("file cannot be null.");
    }
}

bool LockFileImpl::Lock() {
    // Do not attempt to lock again when you already have a lock aquired.
    if (m_lease != nullptr) {
        BOOST_LOG_SEV(*m_logger, severity_level::debug)
            << "Lock already acquired for '" << m_fileName << "', skipping duplicate lock attempt";
        return false;
    }

    BOOST_LOG_SEV(*m_logger, severity_level::debug)
        << "Attempting to acquire blob lease for '" << m_fileName << "' (timeout: " << m_leaseLength.count() << "s)";
    auto start = std::chrono::high_resolution_clock::now();
    auto end = std::chrono::high_resolution_clock::now();
    std::optional<std::string> lastError;
    while ((end - start) < m_leaseLength) {
        try {
            const auto leaseId = ::Azure::Storage::Blobs::BlobLeaseClient::CreateUniqueLeaseId();
            m_lease = std::make_unique<::Azure::Storage::Blobs::BlobLeaseClient>(*m_file, leaseId);
            const auto response = m_lease->Acquire(m_leaseLength);
            assert(response.Value.LeaseId == leaseId);

            lastError.reset();
            break;
        } catch (const ::Azure::Storage::StorageException& e) {
            lastError = e.what();
        }

        end = std::chrono::high_resolution_clock::now();
    }

    if (lastError.has_value()) {
        BOOST_LOG_SEV(*m_logger, severity_level::error)
            << "Failed to acquire blob lease for '" << m_fileName << "' after "
            << std::chrono::duration_cast<std::chrono::seconds>(end - start).count() << "s: " << *lastError;

        try {
            if (m_lease != nullptr) {
                m_lease->Release();
            }
        } catch (...) {
        }

        return false;
    }

    // Set the initial renewal time when lock is acquired
    m_lastRenewalTime = std::chrono::steady_clock::now();
    BOOST_LOG_SEV(*m_logger, severity_level::info) << "Successfully acquired blob lease for '" << m_fileName << "'";
    return true;
}

void LockFileImpl::Renew() const { Renew(Configuration::LeaseRenewalAttemptTimeout); }

void LockFileImpl::Renew(const std::chrono::milliseconds attemptTimeout) const {
    if (m_lease == nullptr) {
        throw std::runtime_error("Cannot renew lease that has not been acquired");
    }

    const auto remaining = RemainingLeaseTime();
    if (remaining <= std::chrono::milliseconds::zero()) {
        const auto timeSinceRenewal = TimeSinceLastRenewal();
        throw std::runtime_error(
            "Cannot renew expired lease. Time since last renewal: " + std::to_string(timeSinceRenewal.count()) +
            " seconds (max: " + std::to_string(m_leaseLength.count()) + " seconds)");
    }

    BOOST_LOG_SEV(*m_logger, severity_level::debug)
        << "Renewing blob lease for '" << m_fileName << "' (time since last renewal: " << TimeSinceLastRenewal().count()
        << "s)";

    // The service starts the new lease period when it processes the request, which is never earlier than the moment
    // the request was sent. Recording the send time keeps the client-side expiry no later than the service's.
    const auto sentAt = std::chrono::steady_clock::now();
    const auto deadline = std::chrono::system_clock::now() + std::min(attemptTimeout, remaining);
    [[maybe_unused]] const auto result =
        m_lease->Renew(::Azure::Storage::Blobs::RenewLeaseOptions{}, ::Azure::Core::Context{}.WithDeadline(deadline));
    m_lastRenewalTime = sentAt;
}

void LockFileImpl::Unlock() {
    if (m_lease == nullptr) {
        throw std::runtime_error("Cannot release lease that has not been acquired");
    }

    BOOST_LOG_SEV(*m_logger, severity_level::debug) << "Releasing blob lease for '" << m_fileName << "'";
    m_lease->Release();
    m_lease.reset();
    BOOST_LOG_SEV(*m_logger, severity_level::debug) << "Successfully released blob lease for '" << m_fileName << "'";
}

std::chrono::seconds LockFileImpl::TimeSinceLastRenewal() const {
    return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - m_lastRenewalTime);
}

std::chrono::milliseconds LockFileImpl::RemainingLeaseTime() const {
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - m_lastRenewalTime);
    return std::chrono::duration_cast<std::chrono::milliseconds>(m_leaseLength) - elapsed;
}

bool LockFileImpl::HasExceededLeaseLength() const { return RemainingLeaseTime() <= std::chrono::milliseconds::zero(); }

void LockFileImpl::unlink() {
    boost::intrusive::list_base_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>::unlink();
}

bool LockFileImpl::is_linked() {
    return boost::intrusive::list_base_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>>::is_linked();
}
} // namespace AVEVA::RocksDB::Plugin::Azure::Impl
