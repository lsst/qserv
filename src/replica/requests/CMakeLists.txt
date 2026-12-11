add_library(replica_requests OBJECT)

add_dependencies(replica_requests replica_proto)

target_sources(replica_requests PRIVATE
    DeleteRequest.cc
    DirectorIndexRequest.cc
    EchoRequest.cc
    FindAllRequest.cc
    FindRequest.cc
    http/HttpCreateReplicaRequest.cc
    http/HttpDeleteReplicaRequest.cc
    http/HttpDirectorIndexRequest.cc
    http/HttpEchoRequest.cc
    http/HttpFindAllRequest.cc
    http/HttpFindRequest.cc
    http/HttpMessenger.cc
    http/HttpMessengerConnector.cc
    http/HttpMessengerRequest.cc
    http/HttpRequest.cc
    http/HttpSqlAlterTablesRequest.cc
    http/HttpSqlCreateDbRequest.cc
    http/HttpSqlCreateIndexesRequest.cc
    http/HttpSqlCreateTableRequest.cc
    http/HttpSqlCreateTablesRequest.cc
    http/HttpSqlDeleteDbRequest.cc
    http/HttpSqlDeleteTablePartitionRequest.cc
    http/HttpSqlDeleteTableRequest.cc
    http/HttpSqlDisableDbRequest.cc
    http/HttpSqlDropIndexesRequest.cc
    http/HttpSqlEnableDbRequest.cc
    http/HttpSqlGetIndexesRequest.cc
    http/HttpSqlGrantAccessRequest.cc
    http/HttpSqlQueryRequest.cc
    http/HttpSqlRemoveTablePartitionsRequest.cc
    http/HttpSqlRequest.cc
    http/HttpSqlRevokeAccessRequest.cc
    http/HttpSqlRowStatsRequest.cc
    http/HttpStatusRequest.cc
    http/HttpStopRequest.cc
    http/HttpSvcMgtRequest.cc
    http/HttpSvcMgtRequestBase.cc
    Messenger.cc
    MessengerConnector.cc
    ReplicationRequest.cc
    Request.cc
    RequestI.cc
    ServiceManagementRequest.cc
    ServiceManagementRequestBase.cc
    SqlAlterTablesRequest.cc
    SqlCreateDbRequest.cc
    SqlCreateIndexesRequest.cc
    SqlCreateTableRequest.cc
    SqlCreateTablesRequest.cc
    SqlDeleteDbRequest.cc
    SqlDeleteTablePartitionRequest.cc
    SqlDeleteTableRequest.cc
    SqlDisableDbRequest.cc
    SqlDropIndexesRequest.cc
    SqlEnableDbRequest.cc
    SqlGetIndexesRequest.cc
    SqlGrantAccessRequest.cc
    SqlQueryRequest.cc
    SqlRemoveTablePartitionsRequest.cc
    SqlRequest.cc
    SqlResultSet.cc
    SqlRowStatsRequest.cc
    StatusRequest.cc
    StopRequest.cc
)

target_link_libraries(replica_requests PUBLIC
    log
)
