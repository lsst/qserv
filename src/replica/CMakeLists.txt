add_library(replica SHARED)

target_compile_options(replica PRIVATE
    -Wno-maybe-uninitialized
)

target_include_directories(replica PRIVATE
    ${XROOTD_INCLUDE_DIRS}
)

target_link_libraries(replica PUBLIC
    replica_apps
    replica_config
    replica_contr
    replica_ingest
    replica_jobs
    replica_mysql
    replica_proto
    replica_qserv
    replica_registry
    replica_requests
    replica_services
    replica_util
    replica_worker
    css
    cconfig
    xrdreq
    xrdsvc
    XrdCl
    XrdSsiLib
    http
    qhttp
    qmeta
    sphgeom
    partition
    protobuf
    boost_system
    log
    pthread
    crypto
    curl
    cpp-httplib
    aws-cpp-sdk-core
    aws-cpp-sdk-s3
)

function(REPLICA_UTILS)
    foreach(UTIL IN ITEMS ${ARGV})
        add_executable(${UTIL})
        target_sources(${UTIL} PRIVATE tools/${UTIL}.cc)
        target_include_directories(${UTIL} PRIVATE ${XROOTD_INCLUDE_DIRS})
        target_link_libraries(${UTIL} PRIVATE
            replica
        )
        install(TARGETS ${UTIL})
    endforeach()
endfunction()

replica_utils(
    qserv-replica-fixup-files
    qserv-replica-master-http
    qserv-replica-registry
    qserv-replica-test-aws-s3
    qserv-replica-test-xrootd-ssi
    qserv-replica-worker
)

install(
    TARGETS replica
)

function(REPLICA_TESTS)
    foreach(TEST IN ITEMS ${ARGV})
        add_executable(${TEST} tests/${TEST}.cc)
        target_link_libraries(${TEST} PUBLIC
            replica
            Boost::unit_test_framework
            Threads::Threads
        )
        add_test(NAME ${TEST} COMMAND ${TEST})
    endforeach()
endfunction()

replica_tests(
    testApplicationParser
    testChunkLocker
    testChunkNumber
    testChunkedTable
    testConnectionParams
    testCsv
    testFileUtils
    testHttpMessenger
    testIngestRequestMgr
    testJson
    testPriorityQueue
    testNamedMutexRegistry
    testMySQLObjNameTrans
    testQueryGenerator
    testReplicaInfo
    testSemanticMap
    testSqlResultSet
    testSqlSchemaUtils
    testTaskSelector
    testTypes
    testConfig
    testProtocolRequestParams
)

add_subdirectory(apps)
add_subdirectory(config)
add_subdirectory(contr)
add_subdirectory(ingest)
add_subdirectory(jobs)
add_subdirectory(mysql)
add_subdirectory(proto)
add_subdirectory(qserv)
add_subdirectory(registry)
add_subdirectory(requests)
add_subdirectory(services)
add_subdirectory(util)
add_subdirectory(worker)
