#include "ydb_common_ut.h"

#include <ydb/library/actors/interconnect/interconnect_impl.h>
#include <ydb/library/testlib/helpers.h>

#include <ydb/core/grpc_services/db_metadata_cache.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <ydb/public/api/grpc/ydb_monitoring_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/monitoring/monitoring.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <algorithm>
#include <utility>

using namespace NYdb;

namespace {

auto MakeMonitoringStub(ui16 port) {
    return Ydb::Monitoring::V1::MonitoringService::NewStub(grpc::CreateChannel(
        TStringBuilder() << "localhost:" << port, grpc::InsecureChannelCredentials()));
}

void AssertNodeCheckSucceeds(const Ydb::Monitoring::NodeCheckResponse& response) {
    const auto& operation = response.operation();
    UNIT_ASSERT_C(operation.ready(), operation.DebugString());
    UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.DebugString());

    Ydb::Monitoring::SelfCheckResult result;
    UNIT_ASSERT_C(operation.result().UnpackTo(&result), operation.DebugString());
    UNIT_ASSERT_VALUES_EQUAL(result.self_check_result(), Ydb::Monitoring::SelfCheck::GOOD);
}

} // namespace

Y_UNIT_TEST_SUITE(YdbMonitoring) {
    Y_UNIT_TEST(SelfCheck) {
        TKikimrWithGrpcAndRootSchema server;
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(
            TDriverConfig()
                .SetEndpoint(location)
                .SetDatabase("/Root"));
        auto client = NYdb::NMonitoring::TMonitoringClient(connection);
        auto result = client.SelfCheck().GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& proto = NYdb::TProtoAccessor::GetProto(result);
        Cerr << proto.DebugString() << Endl;
    }

    Y_UNIT_TEST(SelfCheckWithNodesDying) {
        TKikimrWithGrpcAndRootSchema server({}, {}, {}, false, nullptr, nullptr, 1, 3);
        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(
            TDriverConfig()
                .SetEndpoint(location)
                .SetDatabase("/Root"));
        auto client = NYdb::NMonitoring::TMonitoringClient(connection);
        Sleep(TDuration::Seconds(5));
        ui32 nodeIdxBegin = 0;
        ui32 nodeIdxEnd = server.GetServer().StaticNodes() + server.GetServer().DynamicNodes();
        const TActorId killer = server.GetRuntime()->AllocateEdgeActor(0);
        for (ui32 nodeIdx = nodeIdxBegin; nodeIdx + 1 < nodeIdxEnd; ++nodeIdx) {
            Cerr << "Killing node " << server.GetRuntime()->GetNodeId(nodeIdx) << Endl;
            if (nodeIdx < server.GetServer().StaticNodes()) {
                auto cache = MakeDatabaseMetadataCacheId(server.GetRuntime()->GetNodeId(nodeIdx));
                server.GetRuntime()->Send(new IEventHandle(cache, killer, new TEvents::TEvPoison), nodeIdx);
            } else {
                server.GetServer().DestroyDynamicLocalService(nodeIdx);
            }
            Sleep(TDuration::Seconds(5));
            auto result = client.SelfCheck().GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(SelfCheckWithoutDatabaseListsTenants, forbidRequestsToStaticNodesWithoutDatabase) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetForbidRequestsToStaticNodesWithoutDatabase(forbidRequestsToStaticNodesWithoutDatabase);
        const auto configureServer = [](Tests::TServerSettings& settings) {
            settings.AddStoragePoolType("tenant");
        };
        const TKikimrWithGrpcAndRootSchemaWithAuth server(config, {}, {}, false, nullptr, configureServer);

        Ydb::Cms::CreateDatabaseRequest create;
        create.set_path("/Root/tenant");
        auto* storage = create.mutable_resources()->add_storage_units();
        storage->set_unit_kind("tenant");
        storage->set_count(1);
        server.Tenants_->CreateTenant(std::move(create));

        const ui16 grpc = server.GetPort();
        const TString location = TStringBuilder() << "localhost:" << grpc;

        // Leave the database unset because an explicit /Root filter skips tenant enumeration.
        NYdb::TDriverConfig driverConfig;
        driverConfig
            .SetEndpoint(location)
            .SetAuthToken("root@builtin")
            .SetDiscoveryMode(EDiscoveryMode::Off);

        const NYdb::TDriver driver(driverConfig);
        NYdb::NMonitoring::TMonitoringClient client(driver);

        const NYdb::NMonitoring::TSelfCheckResult result = client.SelfCheck(
            NYdb::NMonitoring::TSelfCheckSettings().ReturnVerboseStatus(true)
        ).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto& proto = NYdb::TProtoAccessor::GetProto(result);
        UNIT_ASSERT_C(std::ranges::any_of(proto.database_status(), [](const auto& db) {
            return db.name() == "/Root/tenant";
        }), proto.DebugString());
    }

    Y_UNIT_TEST_TWIN(ClusterState, forbidRequestsToStaticNodesWithoutDatabase) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetForbidRequestsToStaticNodesWithoutDatabase(forbidRequestsToStaticNodesWithoutDatabase);
        const TKikimrWithGrpcAndRootSchemaWithAuth server(config);

        const ui16 grpc = server.GetPort();
        const TString location = TStringBuilder() << "localhost:" << grpc;

        NYdb::TDriverConfig driverConfig;
        driverConfig
            .SetEndpoint(location)
            .SetAuthToken("root@builtin");

        const NYdb::TDriver driver(driverConfig);
        NYdb::NMonitoring::TMonitoringClient client(driver);

        const NYdb::NMonitoring::TClusterStateResult result = client.ClusterState().GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto& proto = NYdb::TProtoAccessor::GetProto(result);
        UNIT_ASSERT(std::ranges::any_of(proto.blocks(), [](const auto& block) {
            return block.name() == "cluster_state" && !block.content().empty();
        }));
    }

    Y_UNIT_TEST(NodeCheckWithoutTokenWhenAuthRequired) {
        NKikimrConfig::TAppConfig config;
        config.MutableDomainsConfig()->MutableSecurityConfig()->SetEnforceUserTokenRequirement(true);
        const TKikimrWithGrpcAndRootSchemaWithAuth server(config);

        const auto stub = MakeMonitoringStub(server.GetPort());
        grpc::ClientContext context;
        Ydb::Monitoring::NodeCheckResponse response;

        const grpc::Status status = stub->NodeCheck(&context, {}, &response);
        UNIT_ASSERT_C(status.ok(), status.error_message());
        AssertNodeCheckSucceeds(response);
    }

    Y_UNIT_TEST_TWIN(NodeCheckWithoutDatabase, forbidRequestsToStaticNodesWithoutDatabase) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetForbidRequestsToStaticNodesWithoutDatabase(forbidRequestsToStaticNodesWithoutDatabase);
        const TKikimrWithGrpcAndRootSchemaWithAuth server(config);

        const auto stub = MakeMonitoringStub(server.GetPort());
        grpc::ClientContext context;
        Ydb::Monitoring::NodeCheckResponse response;

        const grpc::Status status = stub->NodeCheck(&context, {}, &response);
        UNIT_ASSERT_C(status.ok(), status.error_message());
        AssertNodeCheckSucceeds(response);
    }

    Y_UNIT_TEST_QUAD(NodeCheckWithInvalidToken, enforceUserTokenRequirement, enforceUserTokenCheckRequirement) {
        NKikimrConfig::TAppConfig config;
        auto* securityConfig = config.MutableDomainsConfig()->MutableSecurityConfig();
        securityConfig->SetEnforceUserTokenRequirement(enforceUserTokenRequirement);
        securityConfig->SetEnforceUserTokenCheckRequirement(enforceUserTokenCheckRequirement);
        const TKikimrWithGrpcAndRootSchemaWithAuth server(config);

        const auto stub = MakeMonitoringStub(server.GetPort());
        grpc::ClientContext context;
        context.AddMetadata("x-ydb-auth-ticket", "invalid token");
        Ydb::Monitoring::NodeCheckResponse response;

        const grpc::Status status = stub->NodeCheck(&context, {}, &response);
        if (enforceUserTokenCheckRequirement) {
            UNIT_ASSERT_VALUES_EQUAL_C(status.error_code(), grpc::StatusCode::UNAUTHENTICATED, status.error_message());
        } else {
            UNIT_ASSERT_C(status.ok(), status.error_message());
            AssertNodeCheckSucceeds(response);
        }
    }
}
