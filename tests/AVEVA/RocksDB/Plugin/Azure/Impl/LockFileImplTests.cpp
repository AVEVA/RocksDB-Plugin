// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2025 AVEVA

#include "AVEVA/RocksDB/Plugin/Azure/Impl/LockFileImpl.hpp"

#include <azure/core/http/transport.hpp>
#include <azure/core/exception.hpp>
#include <azure/storage/blobs.hpp>
#include <boost/log/sources/severity_logger.hpp>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

using AVEVA::RocksDB::Plugin::Azure::Impl::LockFileImpl;
using namespace std::chrono_literals;

namespace {
/// <summary>
/// Answers lease acquire requests immediately and delays every other request (renewals), honoring the request's
/// context the same way the real transport does so a deadline cancels a slow response.
/// </summary>
class SlowRenewTransport final : public ::Azure::Core::Http::HttpTransport {
  public:
    std::chrono::milliseconds renewDelay{0};
    std::atomic<bool> delayRenewals{false};

    std::unique_ptr<::Azure::Core::Http::RawResponse>
    Send(::Azure::Core::Http::Request& request, ::Azure::Core::Context const& context) override {
        // GetHeaders returns by value, so keep a copy alive while reading from it.
        const auto headers = request.GetHeaders();
        const auto action = headers.find("x-ms-lease-action");
        const bool isAcquire = action != headers.end() && action->second == "acquire";
        if (!isAcquire && delayRenewals) {
            const auto until = std::chrono::steady_clock::now() + renewDelay;
            while (std::chrono::steady_clock::now() < until) {
                context.ThrowIfCancelled();
                std::this_thread::sleep_for(10ms);
            }
        }

        const auto code = isAcquire ? ::Azure::Core::Http::HttpStatusCode::Created : ::Azure::Core::Http::HttpStatusCode::Ok;
        auto response = std::make_unique<::Azure::Core::Http::RawResponse>(1, 1, code, isAcquire ? "Created" : "OK");
        const auto proposed = headers.find("x-ms-proposed-lease-id");
        response->SetHeader(
            "x-ms-lease-id", proposed != headers.end() ? proposed->second : headers.at("x-ms-lease-id"));
        response->SetHeader("ETag", "\"0x8D\"");
        response->SetHeader("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
        static const std::vector<uint8_t> emptyBody;
        // The pipeline reads the body of buffered responses, so an empty stream is required.
        response->SetBodyStream(std::make_unique<::Azure::Core::IO::MemoryBodyStream>(emptyBody));
        return response;
    }
};

struct LockFileFixture {
    std::shared_ptr<SlowRenewTransport> transport = std::make_shared<SlowRenewTransport>();
    std::unique_ptr<LockFileImpl> lockFile;

    explicit LockFileFixture(std::chrono::seconds leaseLength) {
        ::Azure::Storage::Blobs::BlobClientOptions options;
        options.Transport.Transport = transport;
        options.Retry.MaxRetries = 0;
        auto blob = std::make_unique<::Azure::Storage::Blobs::PageBlobClient>(
            "https://account.blob.core.windows.net/container/lock", options);
        auto logger =
            std::make_shared<boost::log::sources::severity_logger_mt<boost::log::trivial::severity_level>>();
        lockFile = std::make_unique<LockFileImpl>(std::move(blob), leaseLength, logger, "lock");
    }
};
} // namespace

TEST(LockFileImplTests, Renew_SlowResponse_IsCancelledByAttemptDeadline) {
    LockFileFixture fixture(20s);
    ASSERT_TRUE(fixture.lockFile->Lock());

    fixture.transport->renewDelay = 30s;
    fixture.transport->delayRenewals = true;

    const auto start = std::chrono::steady_clock::now();
    EXPECT_THROW(fixture.lockFile->Renew(200ms), ::Azure::Core::OperationCancelledException);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
}

TEST(LockFileImplTests, Renew_Success_RecordsSendTimeNotCompletionTime) {
    LockFileFixture fixture(3s);
    ASSERT_TRUE(fixture.lockFile->Lock());

    fixture.transport->renewDelay = 1500ms;
    fixture.transport->delayRenewals = true;

    ASSERT_NO_THROW(fixture.lockFile->Renew(10s));

    // Had the completion time been recorded, nearly the whole 3s lease would remain.
    const auto remaining = fixture.lockFile->RemainingLeaseTime();
    EXPECT_GT(remaining, 0ms);
    EXPECT_LT(remaining, 2s);
}
