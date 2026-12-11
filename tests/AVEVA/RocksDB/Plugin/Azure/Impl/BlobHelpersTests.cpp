// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 AVEVA

#include "AVEVA/RocksDB/Plugin/Azure/Impl/BlobHelpers.hpp"
#include "AVEVA/RocksDB/Plugin/Azure/Impl/ClientFactory.hpp"
#include "AVEVA/RocksDB/Plugin/Azure/RequestFailedException.hpp"

#include "FakeHttpClient.hpp"
#include "Fakes/BackgroundPump.hpp"
#include "TestSupport.hpp"

#include <AVEVA/AzureClient/Credentials.hpp>

#include <gtest/gtest.h>

#include <memory>

#include <chrono>
#include <cstdlib>
#include <limits>
#include <optional>
#include <thread>
#include <tuple>
#include <typeinfo>
#include <vector>

using AVEVA::HttpResponse;
using AVEVA::AzureClient::Tests::FakeHttpClient;
using AVEVA::AzureClient::Tests::MakeAzureErrorResponse;
using AVEVA::AzureClient::Tests::MakeBlobContainerClientOptions;
using AVEVA::AzureClient::Tests::MakeCanonicalSuccessHeaders;
using AVEVA::RocksDB::Plugin::Azure::RequestFailedException;
using BlobContainerClient = AVEVA::AzureClient::Tests::BlobContainerClient;
namespace BlobHelpers = AVEVA::RocksDB::Plugin::Azure::Impl::BlobHelpers;
namespace Core = AVEVA::RocksDB::Plugin::Core;
namespace ClientFactory = AVEVA::RocksDB::Plugin::Azure::Impl::ClientFactory;

namespace {
class BlobHelpersTests : public ::testing::Test {
  protected:
    FakeHttpClient m_httpClient;
    AVEVA::RocksDB::Plugin::Azure::Impl::Tests::BackgroundPump m_pump{m_httpClient};
};

TEST_F(BlobHelpersTests, ForbiddenIsNotRetried) {
    m_httpClient.EnqueueResponse(
        MakeAzureErrorResponse(::AVEVA::HttpStatusCode{403}, "AuthorizationFailure", "no", "id"));
    BlobContainerClient client(m_httpClient, MakeBlobContainerClientOptions("cont"));

    EXPECT_THROW(BlobHelpers::CreateContainerIfNotExists(client, 5, std::chrono::milliseconds(1)),
                 RequestFailedException);
    EXPECT_EQ(m_httpClient.RequestCount(), 1U);
}

TEST_F(BlobHelpersTests, ConflictIsRetriedUntilSuccess) {
    m_httpClient.EnqueueResponse(
        MakeAzureErrorResponse(::AVEVA::HttpStatusCode{409}, "ContainerBeingDeleted", "busy", "id"));
    m_httpClient.EnqueueResponse(
        MakeAzureErrorResponse(::AVEVA::HttpStatusCode{409}, "ContainerBeingDeleted", "busy", "id"));
    m_httpClient.EnqueueResponse(HttpResponse{::AVEVA::HttpStatusCode{201}, MakeCanonicalSuccessHeaders({}), ""});
    BlobContainerClient client(m_httpClient, MakeBlobContainerClientOptions("cont"));

    EXPECT_NO_THROW(BlobHelpers::CreateContainerIfNotExists(client, 5, std::chrono::milliseconds(1)));
    EXPECT_EQ(m_httpClient.RequestCount(), 3U);
}

TEST_F(BlobHelpersTests, RetriesAreBounded) {
    for (int i = 0; i < 3; ++i) {
        m_httpClient.EnqueueResponse(
            MakeAzureErrorResponse(::AVEVA::HttpStatusCode{409}, "ContainerBeingDeleted", "busy", "id"));
    }
    BlobContainerClient client(m_httpClient, MakeBlobContainerClientOptions("cont"));

    EXPECT_THROW(BlobHelpers::CreateContainerIfNotExists(client, 3, std::chrono::milliseconds(1)),
                 RequestFailedException);
    EXPECT_EQ(m_httpClient.RequestCount(), 3U);
}
TEST(FileSizeMetadataTests, ParsesValidAndMissingValues) {
    AVEVA::AzureClient::Models::BlobProperties properties;
    EXPECT_EQ(0, BlobHelpers::FileSizeFromProperties(properties));
    properties.Metadata.emplace("filesize", "4096");
    EXPECT_EQ(4096, BlobHelpers::FileSizeFromProperties(properties));
}

TEST(FileSizeMetadataTests, MalformedValuesThrowDescriptiveError) {
    for (const char* value : {"abc", "12x", "", "-5", "99999999999999999999"}) {
        AVEVA::AzureClient::Models::BlobProperties properties;
        properties.Metadata.emplace("filesize", value);
        try {
            BlobHelpers::FileSizeFromProperties(properties, "000001.sst");
            ADD_FAILURE() << "expected throw for '" << value << "'";
        } catch (const std::runtime_error& ex) {
            EXPECT_NE(std::string(ex.what()).find(value), std::string::npos);
            EXPECT_NE(std::string(ex.what()).find("000001.sst"), std::string::npos);
        }
    }
}

class ScopedEnv {
  public:
    ScopedEnv(const char* name, const char* value) : m_name(name) {
        // Restore the previous value on exit so later tests in the same process still see it.
        if (const char* previous = std::getenv(name)) {
            m_previous = previous;
        }
        Set(value);
    }
    ~ScopedEnv() { Set(m_previous ? m_previous->c_str() : nullptr); }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;

  private:
    void Set(const char* value) const {
#ifdef _WIN32
        _putenv_s(m_name, value == nullptr ? "" : value);
#else
        if (value == nullptr) {
            unsetenv(m_name);
        } else {
            setenv(m_name, value, 1);
        }
#endif
    }
    const char* m_name;
    std::optional<std::string> m_previous;
};

std::vector<const std::type_info*> SourceTypes(const std::optional<std::string>& managedIdentityId) {
    boost::asio::io_context context;
    const auto runtime = std::make_shared<AVEVA::RocksDB::Plugin::Azure::Impl::ClientRuntime>(context);
    namespace Models = AVEVA::RocksDB::Plugin::Azure::Models;
    const Models::ChainedCredentialInfo info(
        Models::DbName{"db"}, Models::AccountUrl{"https://acct.blob.core.windows.net"}, Models::ClientId{"sp"},
        Models::ClientSecret{"secret"}, Models::TenantId{"tenant"},
        managedIdentityId ? std::optional(Models::ManagedIdentityId{*managedIdentityId}) : std::nullopt);
    std::vector<const std::type_info*> types;
    for (const auto& source : ClientFactory::CreateCredentialSources(runtime, info)) {
        types.push_back(&source->Type());
    }
    return types;
}

TEST(CredentialChainTests, DefaultsToServicePrincipalOnlyWithoutManagedIdentityId) {
    const ScopedEnv tenant("AZURE_TENANT_ID", nullptr);
    const ScopedEnv client("AZURE_CLIENT_ID", nullptr);
    const ScopedEnv secret("AZURE_CLIENT_SECRET", nullptr);
    const ScopedEnv tokenFile("AZURE_FEDERATED_TOKEN_FILE", nullptr);

    const auto types = SourceTypes(std::nullopt);

    ASSERT_EQ(types.size(), 1U);
    EXPECT_EQ(*types[0], typeid(AVEVA::AzureClient::ClientSecretCredential));
}

TEST(CredentialChainTests, ManagedIdentityIsAddedWhenIdConfigured) {
    const ScopedEnv tenant("AZURE_TENANT_ID", nullptr);
    const ScopedEnv client("AZURE_CLIENT_ID", nullptr);
    const ScopedEnv secret("AZURE_CLIENT_SECRET", nullptr);
    const ScopedEnv tokenFile("AZURE_FEDERATED_TOKEN_FILE", nullptr);

    const auto types = SourceTypes("managed-id");

    ASSERT_EQ(types.size(), 2U);
    EXPECT_EQ(*types[0], typeid(AVEVA::AzureClient::ClientSecretCredential));
    EXPECT_EQ(*types[1], typeid(AVEVA::AzureClient::ManagedIdentityCredential));
}

TEST(CredentialChainTests, EnvironmentAndWorkloadIdentityAreAddedWhenConfigured) {
    const ScopedEnv tenant("AZURE_TENANT_ID", "t");
    const ScopedEnv client("AZURE_CLIENT_ID", "c");
    const ScopedEnv secret("AZURE_CLIENT_SECRET", "s");
    const ScopedEnv tokenFile("AZURE_FEDERATED_TOKEN_FILE", "/tmp/token");

    const auto types = SourceTypes("managed-id");

    ASSERT_EQ(types.size(), 4U);
    EXPECT_EQ(*types[0], typeid(AVEVA::AzureClient::ClientSecretCredential));
    EXPECT_EQ(*types[1], typeid(AVEVA::AzureClient::ManagedIdentityCredential));
    EXPECT_EQ(*types[2], typeid(AVEVA::AzureClient::ClientSecretCredential));
    EXPECT_EQ(*types[3], typeid(AVEVA::AzureClient::WorkloadIdentityCredential));
}

TEST(CredentialChainTests, PartialEnvironmentIsIgnored) {
    const ScopedEnv tenant("AZURE_TENANT_ID", "t");
    const ScopedEnv client("AZURE_CLIENT_ID", "c");
    const ScopedEnv secret("AZURE_CLIENT_SECRET", nullptr);
    const ScopedEnv tokenFile("AZURE_FEDERATED_TOKEN_FILE", nullptr);

    EXPECT_EQ(SourceTypes(std::nullopt).size(), 1U);
}
TEST(BlobHelpersCredentialLifetimeTests, ServicePrincipalCredentialKeepsHttpClientAlive) {
    boost::asio::io_context context;
    auto runtime = std::make_shared<AVEVA::RocksDB::Plugin::Azure::Impl::ClientRuntime>(context);
    const std::weak_ptr<AVEVA::HttpClient> weak = runtime->SharedHttpClient();
    auto credential =
        ClientFactory::CreateClientSecretCredential(runtime, AVEVA::RocksDB::Plugin::Azure::Models::TenantId{"tenant"},
                                                    AVEVA::RocksDB::Plugin::Azure::Models::ClientId{"client"},
                                                    AVEVA::RocksDB::Plugin::Azure::Models::ClientSecret{"secret"});

    runtime.reset();
    EXPECT_FALSE(weak.expired());

    credential.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(BlobHelpersCredentialLifetimeTests, PipelinesCredentialKeepsHttpClientAlive) {
    boost::asio::io_context context;
    auto runtime = std::make_shared<AVEVA::RocksDB::Plugin::Azure::Impl::ClientRuntime>(context);
    const std::weak_ptr<AVEVA::HttpClient> weak = runtime->SharedHttpClient();
    auto credential = ClientFactory::CreatePipelinesCredential(runtime, "tenant", "client", "connection", "token");

    runtime.reset();
    EXPECT_FALSE(weak.expired());

    credential.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(PageRoundingTests, ValidSizes_RoundDownAndUpToWholePages) {
    constexpr int64_t page = 512;
    EXPECT_EQ(std::make_pair(int64_t{0}, int64_t{0}), BlobHelpers::RoundToBeginningOfNearestPage(0));
    EXPECT_EQ(std::make_pair(int64_t{1}, int64_t{page}), BlobHelpers::RoundToBeginningOfNearestPage(page + 1));
    EXPECT_EQ(std::make_pair(int64_t{0}, int64_t{page}), BlobHelpers::RoundToEndOfNearestPage(page));
    EXPECT_EQ(std::make_pair(int64_t{1}, int64_t{2 * page}), BlobHelpers::RoundToEndOfNearestPage(page + 1));
}

TEST(PageRoundingTests, NegativeSize_ThrowsInvalidArgument) {
    EXPECT_THROW(std::ignore = BlobHelpers::RoundToBeginningOfNearestPage(-1), std::invalid_argument);
    EXPECT_THROW(std::ignore = BlobHelpers::RoundToEndOfNearestPage(-512), std::invalid_argument);
}

TEST(PageRoundingTests, NearInt64Max_RoundDownSucceedsAndRoundUpThrowsInsteadOfOverflowing) {
    constexpr auto max = std::numeric_limits<int64_t>::max();
    const auto [partial, rounded] = BlobHelpers::RoundToBeginningOfNearestPage(max);
    EXPECT_EQ(max % 512, partial);
    EXPECT_EQ(max - partial, rounded);

    EXPECT_THROW(std::ignore = BlobHelpers::RoundToEndOfNearestPage(max), std::invalid_argument);
    EXPECT_EQ(std::make_pair(int64_t{0}, rounded), BlobHelpers::RoundToEndOfNearestPage(rounded));
}

TEST(RequireFullDownloadTests, RequireFullDownload_MatchingCount_DoesNotThrow) {
    EXPECT_NO_THROW(
        BlobHelpers::RequireFullDownload("f", Core::ByteOffset{512}, Core::ByteCount{512}, Core::ByteCount{512}));
}

TEST(RequireFullDownloadTests, RequireFullDownload_ShortOrLongCount_ThrowsWithFileAndRangeContext) {
    for (const uint64_t actual : {uint64_t{0}, uint64_t{100}, uint64_t{600}}) {
        try {
            BlobHelpers::RequireFullDownload("file.sst", Core::ByteOffset{1024}, Core::ByteCount{512},
                                             Core::ByteCount{actual});
            FAIL() << "expected RequestFailedException";
        } catch (const RequestFailedException& e) {
            const std::string what = e.what();
            EXPECT_NE(what.find("file.sst"), std::string::npos);
            EXPECT_NE(what.find("1024"), std::string::npos);
            EXPECT_NE(what.find(std::to_string(actual)), std::string::npos);
        }
    }
}

} // namespace
