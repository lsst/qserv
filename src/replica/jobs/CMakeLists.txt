add_library(replica_jobs OBJECT)
target_sources(replica_jobs PRIVATE
    AbortTransactionJob.cc
    ClusterHealthJob.cc
    CreateReplicaJob.cc
    DeleteReplicaJob.cc
    DeleteWorkerJob.cc
    FindAllJob.cc
    FixUpJob.cc
    FixUpFilesJob.cc
    DirectorIndexJob.cc
    Job.cc
    MoveReplicaJob.cc
    PurgeJob.cc
    QservGetReplicasJob.cc
    QservStatusJob.cc
    QservSyncJob.cc
    RebalanceJob.cc
    ReplicateJob.cc
    ServiceManagementJob.cc
    SqlAlterTablesJob.cc
    SqlCreateDbJob.cc
    SqlCreateIndexesJob.cc
    SqlCreateTableJob.cc
    SqlCreateTablesJob.cc
    SqlDeleteDbJob.cc
    SqlDeleteTableJob.cc
    SqlDeleteTablePartitionJob.cc
    SqlDisableDbJob.cc
    SqlDropIndexesJob.cc
    SqlEnableDbJob.cc
    SqlGetIndexesJob.cc
    SqlGrantAccessJob.cc
    SqlJob.cc
    SqlJobResult.cc
    SqlPersistSubChunksJob.cc
    SqlQueryJob.cc
    SqlRemoveTablePartitionsJob.cc
    SqlRevokeAccessJob.cc
    SqlRowStatsJob.cc
    VerifyJob.cc
)
target_compile_definitions(replica_jobs PRIVATE
    QSERV_REPLICA_PROTOCOL_HTTP=1
)
target_link_libraries(replica_jobs PUBLIC
    log
)
