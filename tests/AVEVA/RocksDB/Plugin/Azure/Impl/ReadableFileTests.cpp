// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2025 AVEVA

#include "AVEVA/RocksDB/Plugin/Azure/Impl/Configuration.hpp"
#include "AVEVA/RocksDB/Plugin/Azure/Impl/ReadableFileImpl.hpp"
#include "AVEVA/RocksDB/Plugin/Azure/RequestFailedException.hpp"

#include "Fakes/FakeBlobEnvironment.hpp"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <thread>

using AVEVA::RocksDB::Plugin::Azure::RequestFailedException;
using AVEVA::RocksDB::Plugin::Azure::Impl::Configuration;
using AVEVA::RocksDB::Plugin::Azure::Impl::ReadableFileDetail::ETagMatch;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeBlobEnvironment;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeBlobServer;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeReadableFile;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeReadableFileImpl;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeReadWriteFileImpl;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeSequentialFileImpl;
using AVEVA::RocksDB::Plugin::Azure::Impl::Tests::FakeWriteableFileImpl;
using boost::log::sources::severity_logger_mt;
using boost::log::trivial::severity_level;

class ReadableFileTests : public ::testing::Test {
  protected:
    static const constexpr int64_t DefaultBlobSize = AVEVA::RocksDB::Plugin::Azure::Impl::SignedPageSize * 2;
    FakeBlobEnvironment m_env;
    std::shared_ptr<severity_logger_mt<severity_level>> m_logger =
        std::make_shared<severity_logger_mt<severity_level>>();

    std::shared_ptr<FakeReadableFileImpl> MakeFile() {
        return std::make_shared<FakeReadableFileImpl>("test.sst", m_env.Runtime, m_env.Client, nullptr, m_logger);
    }
};

TEST_F(ReadableFileTests, Constructor_InitializesWithBlobSize) {
    constexpr int64_t expectedSize = AVEVA::RocksDB::Plugin::Azure::Impl::SignedPageSize;
    m_env.Fill(expectedSize);

    const auto file = MakeFile();

    EXPECT_EQ(expectedSize, file->GetSize());
}

TEST_F(ReadableFileTests, RandomRead_WithoutCache_ReadsFromBlob) {
    constexpr int64_t offset = 50;
    constexpr int64_t bytesToRead = 100;
    m_env.Fill(DefaultBlobSize, 'B');
    std::vector<char> buffer(bytesToRead);
    const auto file = MakeFile();

    const auto bytesRead = file->RandomRead(offset, bytesToRead, buffer.data());

    EXPECT_EQ(bytesToRead, bytesRead);
    EXPECT_EQ(std::vector<char>(bytesToRead, 'B'), buffer);
    ASSERT_EQ(1U, m_env.Blob->Downloads.size());
    EXPECT_EQ(offset, m_env.Blob->Downloads[0].Offset);
    EXPECT_EQ(bytesToRead, m_env.Blob->Downloads[0].Length);
}

TEST_F(ReadableFileTests, RandomRead_RequestMoreThanAvailable_ReadsOnlyAvailableBytes) {
    constexpr int64_t blobSize = 200;
    constexpr int64_t offset = 150;
    constexpr int64_t bytesToRead = 100;
    constexpr int64_t expectedBytes = 50; // Only 50 bytes available from offset 150 in a 200 byte blob
    m_env.Fill(blobSize, 'C');
    std::vector<char> buffer(bytesToRead);
    const auto file = MakeFile();

    const auto bytesRead = file->RandomRead(offset, bytesToRead, buffer.data());

    EXPECT_EQ(expectedBytes, bytesRead);
    ASSERT_EQ(1U, m_env.Blob->Downloads.size());
    EXPECT_EQ(expectedBytes, m_env.Blob->Downloads[0].Length);
}

TEST_F(ReadableFileTests, RandomRead_AtEndOfFile_ReturnsZero) {
    constexpr int64_t blobSize = 100;
    m_env.Fill(blobSize);
    std::vector<char> buffer(50);
    const auto file = MakeFile();

    const auto bytesRead = file->RandomRead(blobSize, 50, buffer.data());

    EXPECT_EQ(0, bytesRead);
    EXPECT_TRUE(m_env.Blob->Downloads.empty());
}

TEST_F(ReadableFileTests, RandomReadAsync_ReadsFromBlobIntoTheBuffer) {
    constexpr int64_t blobSize = 200;
    m_env.Fill(blobSize, 'D');
    std::vector<char> buffer(100);
    const auto file =
        std::make_shared<FakeReadableFileImpl>("test.sst", m_env.Runtime, m_env.Client, nullptr, m_logger);

    // Asks for more than remains after offset 150, so the read is trimmed to the end of the blob.
    const auto bytesRead = AVEVA::RocksDB::Plugin::Azure::Impl::Block(
        *m_env.Client, FakeReadableFileImpl::RandomReadAsync(file, 150, 100, buffer.data()));

    EXPECT_EQ(50, bytesRead);
    EXPECT_EQ(std::vector<char>(50, 'D'), std::vector<char>(buffer.begin(), buffer.begin() + 50));
    ASSERT_EQ(1U, m_env.Blob->Downloads.size());
    EXPECT_EQ(150, m_env.Blob->Downloads[0].Offset);
}

TEST_F(ReadableFileTests, RandomReadAsync_DownloadFails_ThrowsFromTheAwaitable) {
    m_env.Fill(DefaultBlobSize);
    m_env.Blob->Fault =
        [](const FakeBlobServer::Operation operation) -> std::optional<AVEVA::AzureClient::BlobStorageError> {
        if (operation == FakeBlobServer::Operation::DownloadToBuffer) {
            return FakeBlobServer::Error(AVEVA::HttpStatus::InternalServerError, "InternalError");
        }
        return std::nullopt;
    };
    std::vector<char> buffer(100);
    const auto file =
        std::make_shared<FakeReadableFileImpl>("test.sst", m_env.Runtime, m_env.Client, nullptr, m_logger);

    EXPECT_THROW(AVEVA::RocksDB::Plugin::Azure::Impl::Block(
                     *m_env.Client, FakeReadableFileImpl::RandomReadAsync(file, 50, 100, buffer.data())),
                 RequestFailedException);
}

TEST_F(ReadableFileTests, GetSize_ReturnsCorrectSize) {
    constexpr int64_t expectedSize = 5000;
    m_env.Fill(expectedSize);

    const auto file = MakeFile();

    EXPECT_EQ(expectedSize, file->GetSize());
}

TEST_F(ReadableFileTests, RandomRead_DownloadFails_PropagatesTheError) {
    m_env.Fill(DefaultBlobSize);
    m_env.Blob->Fault =
        [](const FakeBlobServer::Operation operation) -> std::optional<AVEVA::AzureClient::BlobStorageError> {
        if (operation == FakeBlobServer::Operation::DownloadToBuffer) {
            return FakeBlobServer::Error(AVEVA::HttpStatus::InternalServerError, "InternalError");
        }
        return std::nullopt;
    };
    const auto file = MakeFile();
    std::vector<char> buffer(100);

    EXPECT_THROW([[maybe_unused]] auto n = file->RandomRead(50, 100, buffer.data()), RequestFailedException);
}

TEST_F(ReadableFileTests, RandomRead_EmptyBlob_ReturnsZero) {
    m_env.Fill(0);
    std::vector<char> buffer(100);
    const auto file = MakeFile();

    const auto bytesRead = file->RandomRead(0, 100, buffer.data());

    EXPECT_EQ(0, bytesRead);
    EXPECT_TRUE(m_env.Blob->Downloads.empty());
}

TEST_F(ReadableFileTests, Constructor_FetchesSizeAndEtagWithOneMetadataCall) {
    m_env.Fill(1024);

    const auto file = MakeFile();

    EXPECT_EQ(1, m_env.Blob->PropertiesRequests.Value());
    EXPECT_EQ(file->HasETag(m_env.Blob->ETag()), ETagMatch::Matches);
}

TEST_F(ReadableFileTests, RandomRead_AtStaleEndOfBlob_RefreshesWithExactlyOnePropertiesCall) {
    m_env.Fill(1024, 'O');
    const auto file = MakeFile();
    m_env.Fill(2048, 'N');
    m_env.Blob->SetETag("grown");
    const int before = m_env.Blob->PropertiesRequests.Value();
    std::vector<char> buffer(100);

    const auto bytesRead = file->RandomRead(1024, 100, buffer.data());

    EXPECT_EQ(100, bytesRead);
    EXPECT_EQ(std::vector<char>(100, 'N'), buffer);
    EXPECT_EQ(before + 1, m_env.Blob->PropertiesRequests.Value());
}
TEST_F(ReadableFileTests, GetSize_RefreshesWithOneMetadataCallOnceTheCachedMetadataIsOlderThanTheTtl) {
    m_env.Fill(1024);
    const auto file = MakeFile();
    m_env.Blob->SetSize(2048);
    m_env.AdvanceMetadataClock(Configuration::MetadataCacheTtl);

    EXPECT_EQ(2048, file->GetSize());
    EXPECT_EQ(2, m_env.Blob->PropertiesRequests.Value());
}

TEST_F(ReadableFileTests, GetSize_OneTickBeforeTheTtlElapses_IsStillServedFromCachedMetadata) {
    m_env.Fill(1024);
    const auto file = MakeFile();
    m_env.Blob->SetSize(2048);
    m_env.AdvanceMetadataClock(Configuration::MetadataCacheTtl - std::chrono::milliseconds(1));

    EXPECT_EQ(1024, file->GetSize());
    EXPECT_EQ(1, m_env.Blob->PropertiesRequests.Value());
}

TEST_F(ReadableFileTests, GetSize_WithinTheTtl_IsServedFromCachedMetadata) {
    m_env.Fill(1024);
    const auto file = MakeFile();
    m_env.Blob->SetSize(2048);

    EXPECT_EQ(1024, file->GetSize());
    EXPECT_EQ(1024, file->GetSize());
    EXPECT_EQ(1, m_env.Blob->PropertiesRequests.Value());
}

TEST_F(ReadableFileTests, RandomRead_GivesUpWhenBlobKeepsChanging) {
    m_env.Fill(1024);
    m_env.Blob->Fault =
        [](const FakeBlobServer::Operation operation) -> std::optional<AVEVA::AzureClient::BlobStorageError> {
        if (operation == FakeBlobServer::Operation::DownloadToBuffer) {
            return FakeBlobServer::Error(AVEVA::HttpStatus::PreconditionFailed, "ConditionNotMet");
        }
        return std::nullopt;
    };
    const auto file = MakeFile();
    std::vector<char> buffer(16);

    EXPECT_THROW([[maybe_unused]] auto n = file->RandomRead(0, 16, buffer.data()), RequestFailedException);
}

TEST(ReadDeadlineTests, DeadlineAfter_SaturatesExtremeTimeoutsInsteadOfOverflowingTheClock) {
    using AVEVA::RocksDB::Plugin::Azure::Impl::ReadableFileDetail::DeadlineAfter;
    const auto before = std::chrono::steady_clock::now();

    EXPECT_FALSE(DeadlineAfter(std::chrono::milliseconds::min()).has_value());
    EXPECT_FALSE(DeadlineAfter(std::chrono::milliseconds::zero()).has_value());
    const auto huge = DeadlineAfter(std::chrono::milliseconds::max());
    ASSERT_TRUE(huge.has_value());
    EXPECT_GT(*huge, before + std::chrono::hours{24 * 365});

    const auto shortDeadline = DeadlineAfter(std::chrono::milliseconds{50});
    ASSERT_TRUE(shortDeadline.has_value());
    EXPECT_GE(*shortDeadline, before + std::chrono::milliseconds{50});
    EXPECT_LE(*shortDeadline, std::chrono::steady_clock::now() + std::chrono::milliseconds{50});
}

TEST_F(ReadableFileTests, RandomRead_WalAppendedAfterOpen_ReadsWithoutAnETagCondition)
{
    // Arrange
    constexpr int64_t bytesToRead = 100;
    std::vector<char> buffer(bytesToRead);
    ON_CALL(*m_blobClient, GetEtag())
        .WillByDefault(Return(::Azure::ETag{ "etag" }));

    EXPECT_CALL(*m_blobClient, Download(::testing::A<std::span<char>>(), 0, bytesToRead,
        ::testing::Property(&::Azure::ETag::HasValue, false)))
        .WillOnce(Return(bytesToRead));

    ReadableFileImpl file{ "000012.log", m_blobClient, nullptr, m_logger };

    // Act
    const auto bytesRead = file.RandomRead(0, bytesToRead, buffer.data());

    // Assert
    EXPECT_EQ(bytesToRead, bytesRead);
}

TEST_F(ReadableFileTests, RandomRead_SstDownload_KeepsItsETagCondition)
{
    // Arrange
    constexpr int64_t bytesToRead = 100;
    std::vector<char> buffer(bytesToRead);
    ON_CALL(*m_blobClient, GetEtag())
        .WillByDefault(Return(::Azure::ETag{ "etag" }));

    EXPECT_CALL(*m_blobClient, Download(::testing::A<std::span<char>>(), 0, bytesToRead, ::Azure::ETag{ "etag" }))
        .WillOnce(Return(bytesToRead));

    ReadableFileImpl file{ "000012.sst", m_blobClient, nullptr, m_logger };

    // Act
    const auto bytesRead = file.RandomRead(0, bytesToRead, buffer.data());

    // Assert
    EXPECT_EQ(bytesToRead, bytesRead);
}

TEST_F(ReadableFileTests, RandomRead_WalAtItsEndWhileETagMoved_IsAShortReadNotAnError)
{
    // Arrange
    constexpr uint64_t blobSize = 1024;
    std::vector<char> buffer(100);
    EXPECT_CALL(*m_blobClient, GetSize())
        .WillRepeatedly(Return(blobSize));
    ::testing::Sequence etags;
    EXPECT_CALL(*m_blobClient, GetEtag())
        .InSequence(etags)
        .WillOnce(Return(::Azure::ETag{ "open" }))
        .WillRepeatedly(Return(::Azure::ETag{ "appended" }));

    ReadableFileImpl file{ "000012.log", m_blobClient, nullptr, m_logger };

    // Act
    const auto bytesRead = file.RandomRead(blobSize, 100, buffer.data());

    // Assert
    EXPECT_EQ(0, bytesRead);
}

TEST_F(ReadableFileTests, RandomRead_WalGrewPastTheCachedEnd_ReadsTheNewBytes)
{
    // Arrange
    constexpr uint64_t oldSize = 1024;
    constexpr uint64_t newSize = 2048;
    constexpr int64_t bytesToRead = 100;
    std::vector<char> buffer(bytesToRead);
    EXPECT_CALL(*m_blobClient, GetSize())
        .WillOnce(Return(oldSize))
        .WillRepeatedly(Return(newSize));
    ON_CALL(*m_blobClient, GetEtag())
        .WillByDefault(Return(::Azure::ETag{ "etag" }));
    EXPECT_CALL(*m_blobClient, Download(::testing::A<std::span<char>>(), static_cast<int64_t>(oldSize), bytesToRead,
        ::testing::Property(&::Azure::ETag::HasValue, false)))
        .WillOnce(Return(bytesToRead));

    ReadableFileImpl file{ "000012.log", m_blobClient, nullptr, m_logger };

    // Act
    const auto bytesRead = file.RandomRead(static_cast<int64_t>(oldSize), bytesToRead, buffer.data());

    // Assert
    EXPECT_EQ(bytesToRead, bytesRead);
}
