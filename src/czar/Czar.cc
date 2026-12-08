/*
 * LSST Data Management System
 * Copyright 2015-2016 AURA/LSST.
 *
 * This product includes software developed by the
 * LSST Project (http://www.lsst.org/).
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the LSST License Statement and
 * the GNU General Public License along with this program.  If not,
 * see <https://www.lsstcorp.org/LegalNotices/>.
 */

// Class header
#include "czar/Czar.h"

// System headers
#include <filesystem>
#include <stdexcept>
#include <sys/time.h>
#include <thread>
#include <vector>

// Third-party headers
#include "boost/format.hpp"

// LSST headers
#include "lsst/log/Log.h"

// Qserv headers
#include "cconfig/CzarConfig.h"
#include "cconfig/DataManagementEvent.h"
#include "cconfig/EventService.h"
#include "ccontrol/ConfigMap.h"
#include "ccontrol/UserQueryResources.h"
#include "ccontrol/UserQuerySelect.h"
#include "ccontrol/UserQueryType.h"
#include "css/CssAccess.h"
#include "css/EmptyChunks.h"
#include "czar/ActiveWorker.h"
#include "czar/CzarFamilyMap.h"
#include "czar/CzarErrors.h"
#include "czar/CzarThreads.h"
#include "czar/HttpSvc.h"
#include "czar/MessageTable.h"
#include "czar/CzarRegistry.h"
#include "global/LogContext.h"
#include "http/Client.h"
#include "http/ClientConnPool.h"
#include "http/MetaModule.h"
#include "http/Method.h"
#include "mysql/CsvMemDisk.h"
#include "protojson/UberJobErrorMsg.h"
#include "protojson/UberJobReadyMsg.h"
#include "qdisp/CzarStats.h"
#include "qdisp/Executive.h"
#include "qproc/DatabaseModels.h"
#include "rproc/InfileMerger.h"
#include "sql/SqlConnection.h"
#include "sql/SqlConnectionFactory.h"
#include "sql/SqlResults.h"
#include "util/common.h"
#include "util/FileMonitor.h"
#include "util/IterableFormatter.h"
#include "util/QdispPool.h"
#include "util/String.h"
#include "util/TimeUtils.h"

using namespace std;
namespace fs = std::filesystem;

// This macro is used to convert empty strings into "0" in order to avoid
// problems with calling std::atoi() when the string is empty.
#define ZERO_IF_EMPTY_STR(x) ((x.empty()) ? "0" : (x))

namespace {

LOG_LOGGER _log = LOG_GET("lsst.qserv.czar.Czar");

}  // anonymous namespace

namespace lsst::qserv::czar {

Czar::Ptr Czar::_czar;
uint64_t const Czar::czarStartupTime = millisecSinceEpoch(CLOCK::now());

Czar::Ptr Czar::createCzar(string const& configFilePath, string const& czarName) {
    _czar.reset(new Czar(configFilePath, czarName));
    return _czar;
}

void Czar::_monitor() {
    string const funcN("Czar::_monitor");

    bool familyMapUpdated = false;
    while (_monitorLoop) {
        this_thread::sleep_for(_monitorSleepTime);
        LOGS(_log, LOG_LVL_DEBUG, funcN << " start0");

        // Send appropriate messages to all ActiveWorkers. This will
        // check if workers have died by timeout.
        _czarRegistry->sendActiveWorkersMessages();

        // After one successful read, the czar will depend on EventService for updates.
        // TODO: After EventService is proven to work reliably, remove true.
        if (!familyMapUpdated || true) {
            familyMapUpdated = familyMapRead(TIMEPOINT(chrono::seconds(0)));
        }

        // Try to assign any unassigned jobs to new UberJobs.
        _assignJobsToUberJobs();

        // Check that all chunks are available and put problem chunks in lists.
        updateDatabaseChunks();

        // To prevent anything from slipping through the cracks:
        // Workers will keep trying to transmit results until they think the czar is dead.
        // If a worker thinks the czar died, it will cancel all related jobs that it has,
        // and if the czar sends a status message to that worker, that worker will send back
        // a separate message (see WorkerCzarComIssue) saying it killed everything that this
        // czar gave it. Upon getting this message from a worker, this czar will reassign
        // everything it had sent to that worker.
    }
}

bool Czar::familyMapRead(TIMEPOINT const requestTime) {
    string const funcN("Czar::FamilyMapRead");
    LOGS(_log, LOG_LVL_WARN, funcN << "&&& a");
    bool mapWasUpdated = false;
    LOGS(_log, LOG_LVL_DEBUG, funcN << " start0");
    // Only one thread at a time should do this.
    lock_guard familyUpdateLock(_latestFamilyUpdateMtx);
    LOGS(_log, LOG_LVL_WARN, funcN << "&&& b");
    if (requestTime >= _latestFamilyUpdate || CLOCK::now() - _latestFamilyUpdate > _familyMapMaxUpdateWait) {
        /// Check database for changes in worker chunk assignments and aliveness
        LOGS(_log, LOG_LVL_WARN, funcN << "&&& c");
        try {
            auto familyUpdateStart = CLOCK::now();
            LOGS(_log, LOG_LVL_WARN, funcN << "&&& d");
            if (_czarFamilyMap->read()) {
                LOGS(_log, LOG_LVL_WARN, funcN << "&&& d1");
                // Only do this if there were no problems reading the map.
                _latestFamilyUpdate = familyUpdateStart;
                mapWasUpdated = true;
            }
            LOGS(_log, LOG_LVL_WARN, funcN << "&&& e");
            //  A fresh family map may allow some unassigned jobs to be assigned to UberJobs.
            _assignJobsToUberJobs();
            LOGS(_log, LOG_LVL_WARN, funcN << "&&& f");
        } catch (ChunkMapException const& cmex) {
            // There are probably chunks that don't exist on any alive worker,
            // continue on in hopes that workers will show up with the missing chunks
            // later.
            LOGS(_log, LOG_LVL_ERROR, funcN << " family map read problems " << cmex.what());
            LOGS(_log, LOG_LVL_WARN, funcN << "&&& f1");
        }
    } else {
        LOGS(_log, LOG_LVL_WARN, funcN << "&&& g");
        LOGS(_log, LOG_LVL_DEBUG,
             funcN << " family map read already completed since request time "
                   << util::TimeUtils::timePointToDateTimeString(requestTime, true) << " latestFamilyUpdate="
                   << util::TimeUtils::timePointToDateTimeString(_latestFamilyUpdate, true));
    }

    LOGS(_log, LOG_LVL_WARN, funcN << "&&& h");
    updateDatabaseChunks(mapWasUpdated);  // force update if family map was updated.
    LOGS(_log, LOG_LVL_WARN, funcN << "&&& end");

    // To prevent anything from slipping through the cracks:
    // Workers will keep trying to transmit results until they think the czar is dead.
    // If a worker thinks the czar died, it will cancel all related jobs that it has,
    // and if the czar sends a status message to that worker, that worker will send back
    // a separate message (see WorkerCzarComIssue) saying it killed everything that this
    // czar gave it. Upon getting this message from a worker, this czar will reassign
    // everything it had sent to that worker.
    return mapWasUpdated;
}

void Czar::updateDatabaseChunks(bool forceUpdate) {
    LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks forceUpdate=" << forceUpdate);
    TIMEPOINT const latestActiveWorkerMapUpdate = _czarRegistry->getLatestMapUpdate();
    LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks b");
    if (forceUpdate || latestActiveWorkerMapUpdate > _latestActiveWorkerMapUpdate) {
        LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks c");
        //&&&auto const czarDbChunks = getCzarDatabaseChunks();
        LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks d");
        if (_czarDatabaseChunksPtr != nullptr) {
            LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks e");
            _czarDatabaseChunksPtr->update(_czarFamilyMap, _activeWorkerMap);
        }
    }
    LOGS(_log, LOG_LVL_WARN, "&&& Czar::updateDatabaseChunks end");
}

void Czar::_assignJobsToUberJobs() {
    /// Create new UberJobs (if possible) for all jobs that are
    /// unassigned for any reason.
    map<QueryId, shared_ptr<qdisp::Executive>> execMap;
    {
        // Make a copy of all valid Executives
        lock_guard<mutex> execMapLock(_executiveMapMtx);
        // Use an iterator so it's easy/quick to delete dead weak pointers.
        auto iter = _executiveMap.begin();
        while (iter != _executiveMap.end()) {
            auto qIdKey = iter->first;
            shared_ptr<qdisp::Executive> exec = iter->second.lock();
            if (exec == nullptr) {
                iter = _executiveMap.erase(iter);
            } else {
                execMap[qIdKey] = exec;
                ++iter;
            }
        }
    }
    // Use the copy to create new UberJobs as needed
    for (auto&& [qIdKey, execVal] : execMap) {
        execVal->buildAndSendUberJobs();
    }
}

// Constructors
Czar::Czar(string const& configFilePath, string const& czarName)
        : _czarName(czarName),
          _czarConfig(cconfig::CzarConfig::create(configFilePath, czarName)),
          _idCounter(),
          _uqFactory(),
          _clientToQuery(),
          _monitorSleepTime(_czarConfig->getMonitorSleepTimeMilliSec()),
          _activeWorkerMap(new ActiveWorkerMap(_czarConfig)),
          _fqdn(util::get_current_host_fqdn_wait()),
          _familyMapMaxUpdateWait(std::chrono::seconds(_czarConfig->getFamilyMapMaxUpdateWaitSecs())) {
    // set id counter to milliseconds since the epoch, mod 1 year.
    struct timeval tv;
    gettimeofday(&tv, nullptr);
    const int year = 60 * 60 * 24 * 365;
    _idCounter = uint64_t(tv.tv_sec % year) * 1000 + tv.tv_usec / 1000;

    auto databaseModels = qproc::DatabaseModels::create(_czarConfig->getCssConfigMap(),
                                                        _czarConfig->getMySqlResultConfig());

    // This should to done first as it adds logging context for new threads
    _uqFactory.reset(new ccontrol::UserQueryFactory(databaseModels, _czarName));

    auto const uQSResources = _uqFactory->userQuerySharedResources();
    //&&& should _activeWorkerMap be added to this constructor?
    _czarDatabaseChunksPtr =
            CzarDatabaseChunks::Ptr(new CzarDatabaseChunks(uQSResources->css, uQSResources->secondaryIndex));

    // NOTE: This steps should be done after constructing the query factory where
    //       the name of the Czar gets translated into a numeric identifier.
    _czarConfig->setId(_uqFactory->userQuerySharedResources()->czarId);
    auto const czarId = _czarConfig->id();

    size_t const MB_SIZE_BYTES = 1024 * 1024;
    size_t maxResultTableSizeBytes = _czarConfig->getMaxTableSizeMB() * MB_SIZE_BYTES;
    size_t maxMemToUse = _czarConfig->getMaxTransferMemMB() * MB_SIZE_BYTES;
    string const transferDirectory = _czarConfig->getTransferDir();
    std::size_t const transferMinBytesInMem = _czarConfig->getTransferMinMBInMem() * MB_SIZE_BYTES;

    std::error_code ec;
    bool const created = fs::create_directories(transferDirectory, ec);
    if (ec) {
        LOGS(_log, LOG_LVL_ERROR,
             "Failed to create transfer directory " << transferDirectory << ", error: " << ec.message());
        throw std::system_error(ec, "Failed to create transfer directory " + transferDirectory);
    }
    if (created) {
        LOGS(_log, LOG_LVL_INFO, "Created transfer directory " << transferDirectory);
    }

    mysql::TransferTracker::setup(maxMemToUse, transferDirectory, transferMinBytesInMem,
                                  maxResultTableSizeBytes, czarId);

    // Tell workers to cancel any queries that were submitted before this restart of Czar.
    // Figure out which query (if any) was recorded in Czar databases before the restart.
    // The id will be used as the high-watermark for queries that need to be cancelled.
    // All queries that have identifiers that are strictly less than this one will
    // be affected by the operation.
    if (_czarConfig->notifyWorkersOnCzarRestart()) {
        try {
            QueryId lastQId = _lastQueryIdBeforeRestart();
            _activeWorkerMap->setCzarCancelAfterRestart(_czarConfig->id(), lastQId);
        } catch (std::exception const& ex) {
            LOGS(_log, LOG_LVL_WARN, ex.what());
        }
    }

    _czarFamilyMap = CzarFamilyMap::create(_uqFactory->userQuerySharedResources()->queryMetadata);

    int qPoolSize = _czarConfig->getQdispPoolSize();
    int maxPriority = std::max(0, _czarConfig->getQdispMaxPriority());
    string vectRunSizesStr = _czarConfig->getQdispVectRunSizes();
    vector<int> vectRunSizes = util::String::parseToVectInt(vectRunSizesStr, ":", 1);
    string vectMinRunningSizesStr = _czarConfig->getQdispVectMinRunningSizes();
    vector<int> vectMinRunningSizes = util::String::parseToVectInt(vectMinRunningSizesStr, ":", 0);

    LOGS(_log, LOG_LVL_INFO,
         " qdisp config qPoolSize=" << qPoolSize << " maxPriority=" << maxPriority << " vectRunSizes="
                                    << vectRunSizesStr << " -> " << util::prettyCharList(vectRunSizes)
                                    << " vectMinRunningSizes=" << vectMinRunningSizesStr << " -> "
                                    << util::prettyCharList(vectMinRunningSizes));
    _qdispPool = make_shared<util::QdispPool>(qPoolSize, maxPriority, vectRunSizes, vectMinRunningSizes);

    qdisp::CzarStats::setup(_qdispPool);

    _commandHttpPool = shared_ptr<http::ClientConnPool>(
            new http::ClientConnPool(_czarConfig->getCommandMaxHttpConnections()));

    LOGS(_log, LOG_LVL_INFO, "Creating czar instance with name " << czarName);
    LOGS(_log, LOG_LVL_INFO, "Czar config: " << *_czarConfig);

    // Watch to see if the log configuration is changed.
    // If LSST_LOG_CONFIG is not defined, there's no good way to know what log
    // configuration file is in use.
    string logConfigFile = std::getenv("LSST_LOG_CONFIG");
    if (logConfigFile.empty()) {
        LOGS(_log, LOG_LVL_ERROR,
             "FileMonitor LSST_LOG_CONFIG was blank, no log configuration file to watch.");
    } else {
        LOGS(_log, LOG_LVL_WARN, "logConfigFile=" << logConfigFile);
        _logFileMonitor = make_shared<util::FileMonitor>(logConfigFile);
    }

    // Start the event service for handling events posted by the Replication system.
    _eventService = cconfig::EventService::create(_czarConfig->replicationNumEventThreads());
    _eventService->start();
    LOGS(_log, LOG_LVL_INFO, "Event service started.");

    // Subscribe to events from the Replication system which may require invalidating
    // the CSS cache of the Czar. W/o the invalidation, some of those events would
    // require restarts of the Czar to be able to see the changes in the CSS.
    //
    // Note that the subscription is done via a weak pointer to the EmptyChunks object
    // in order to avoid a situation where the Czar is not able to be destroyed because
    // of a circular reference between the Czar and the EmptyChunks object.
    _eventService->subscribe(
            [emptyChunksWeakPtr = weak_ptr<css::EmptyChunks>(
                     _uqFactory->userQuerySharedResources()->css->getEmptyChunks())](
                    cconfig::DataManagementEvent event) {
                if (auto emptyChunks = emptyChunksWeakPtr.lock(); emptyChunks) {
                    switch (event.type) {
                        case cconfig::DataManagementEvent::Type::DATABASE_PUBLISHED:
                        case cconfig::DataManagementEvent::Type::DATABASE_DELETED:
                        case cconfig::DataManagementEvent::Type::TABLE_DELETED:
                            emptyChunks->clearCache(event.database);
                            break;
                        default:
                            break;
                    }
                }
            },
            "CSS Cache Invalidation");

    _eventService->subscribe(
            [](cconfig::DataManagementEvent event) {
                auto czarPtr = Czar::getCzar();
                if (czarPtr) {
                    switch (event.type) {
                        case cconfig::DataManagementEvent::Type::DATABASE_PUBLISHED:
                            LOGS(_log, LOG_LVL_INFO, "Received DATABASE_PUBLISHED event, FamilyMapUpdate.");
                            czarPtr->familyMapRead(CLOCK::now());
                            break;
                        case cconfig::DataManagementEvent::Type::CHUNK_MAP_REBUILT:
                            LOGS(_log, LOG_LVL_INFO, "Received CHUNK_MAP_REBUILT event, FamilyMapUpdate.");
                            czarPtr->familyMapRead(CLOCK::now());
                            break;
                        default:
                            break;
                    }
                }
            },
            "FamilyMapUpdate");

    // Start the control server for processing Czar management requests sent
    // by the Replication System. Update the port number in the configuration
    // in case if the server is run on the dynamically allocated port.
    _controlHttpSvc = HttpSvc::create(_czarConfig->replicationHttpPort(),
                                      _czarConfig->replicationNumHttpThreads(), _eventService);
    auto const port = _controlHttpSvc->start();
    _czarConfig->setReplicationHttpPort(port);

    // Start special threads.
    startGarbageCollect(_czarConfig);
    startGarbageCollectAsync(_czarConfig);
    startGarbageCollectInProgress(_czarConfig, _uqFactory->userQuerySharedResources()->czarId,
                                  _uqFactory->userQuerySharedResources()->queryMetadata);
    _czarRegistry = CzarRegistry::create(_czarConfig, _activeWorkerMap);

    // Start the monitor thread
    thread monitorThrd(&Czar::_monitor, this);
    _monitorThrd = move(monitorThrd);
}

Czar::~Czar() {
    LOGS(_log, LOG_LVL_DEBUG, "Czar::~Czar()");
    _monitorLoop = false;
    _monitorThrd.join();
    LOGS(_log, LOG_LVL_DEBUG, "Czar::~Czar() end");
}

SubmitResult Czar::submitQuery(string const& query, map<string, string> const& hints) {
    LOGS(_log, LOG_LVL_DEBUG, "New query: " << query << ", hints: " << util::printable(hints));

    util::ConfigStore hintsConfigStore(hints);

    // Analyze query hints
    string clientId = hintsConfigStore.get("client_dst_name");

    // Not being able to get thread id is not fatal,
    // it just means query cannot be associate with particular
    // client/thread and will not be able to be killed later
    int threadId = hintsConfigStore.getInt("server_thread_id", -1);

    string defaultDb = hintsConfigStore.get("db");
    LOGS(_log, LOG_LVL_DEBUG, "Default database is \"" << defaultDb << "\"");

    // make message table name
    string userQueryId = to_string(_idCounter++);
    LOGS(_log, LOG_LVL_DEBUG, "userQueryId: " << userQueryId);
    string resultDb = _czarConfig->getMySqlResultConfig().dbName;
    string const msgTableName = "message_" + userQueryId;
    string const lockName = resultDb + "." + msgTableName;

    // Add logging context with user query ID
    LOG_MDC_SCOPE("TID", userQueryId);

    SubmitResult result;

    // instantiate message table manager
    auto msgTable = make_shared<MessageTable>(lockName, _czarConfig->getMySqlResultConfig());
    try {
        msgTable->lock();
    } catch (std::exception const& exc) {
        result.errorMessage = exc.what();
        return result;
    }

    // make new UserQuery
    // this is atomic
    ccontrol::UserQuery::Ptr uq =
            _uqFactory->newUserQuery(query, defaultDb, getQdispPool(), userQueryId, msgTableName, resultDb);

    // Add logging context with query ID
    QSERV_LOGCONTEXT_QUERY(uq->getQueryId());
    // Generate a log message with the QueryId and the full user query so that problems in the log
    // can be traced back to the source query without accessing the database.
    LOGS(_log, LOG_LVL_WARN,
         "New query:" << query << ", hints:" << util::printable(hints) << " defaultDb:" << defaultDb
                      << " message_table:" << msgTableName);

    // check for errors
    auto error = uq->getError();
    if (not error.empty()) {
        result.errorMessage = uq->getQueryIdString() + " Failed to instantiate query: " + error;
        return result;
    }

    auto resultQuery = uq->getResultQuery();
    result.queryId = uq->getQueryId();

    // spawn background thread to wait until query finishes to unlock,
    // note that lambda stores copies of uq and msgTable.
    auto finalizer = [uq, msgTable]() mutable {
        string qidstr = to_string(uq->getQueryId());
        // Add logging context with query ID
        QSERV_LOGCONTEXT_QUERY(uq->getQueryId());
        LOGS(_log, LOG_LVL_DEBUG, "submitting new query");
        uq->submit();
        ccontrol::QueryState qState = uq->join();
        bool querySuccess = (qState == ccontrol::QueryState::SUCCESS);
        try {
            // This will try to save messages to the message table before unlocking.
            msgTable->unlock(uq, querySuccess);
            if (uq) uq->discard();
        } catch (std::exception const& exc) {
            // TODO? if this fails there is no way to notify client, and client
            // will likely hang because table may still be locked.
            LOGS(_log, LOG_LVL_ERROR, "Query finalization failed (client likely hangs): " << exc.what());
        }
        uq.reset();
    };
    LOGS(_log, LOG_LVL_DEBUG, "starting finalizer thread for query");
    thread finalThread(finalizer);
    finalThread.detach();

    // update/cleanup query map
    _updateQueryHistory(clientId, threadId, uq);

    // return all info to caller
    if (uq->isAsync()) {
        // make separate message and result tables to return info about ASYNC query,
        // we do not need to lock message because result is ready before we return
        string const asyncResultTableName = resultDb + ".result_async_" + userQueryId;
        string const asyncLockName = resultDb + ".message_async_" + userQueryId;
        MessageTable asyncMsgTable(asyncLockName, _czarConfig->getMySqlResultConfig());
        try {
            _makeAsyncResult(asyncResultTableName, uq->getQueryId(), uq->getResultLocation());
            asyncMsgTable.create();
        } catch (std::exception const& exc) {
            result.errorMessage = exc.what();
            return result;
        }

        result.resultTable = asyncResultTableName;
        result.messageTable = asyncLockName;
        if (not asyncResultTableName.empty()) {
            // respond with info about the results table.
            result.resultQuery = "SELECT * FROM " + asyncResultTableName;
        }
    } else {
        result.messageTable = lockName;
        if (not resultQuery.empty()) {
            result.resultTable = resultDb + "." + uq->getResultTableName();
            result.resultQuery = resultQuery;
        }
    }
    LOGS(_log, LOG_LVL_DEBUG,
         "returning result to proxy: resultTable=" << result.resultTable
                                                   << " messageTable=" << result.messageTable
                                                   << " resultQuery=" << result.resultQuery);
    return result;
}

void Czar::killQuery(string const& query, string const& clientId) {
    LOGS(_log, LOG_LVL_INFO, "KILL query: " << query << ", clientId: " << clientId);

    // the query can be one of:
    //   "KILL QUERY NNN" - kills currently running query in thread NNN
    //   "KILL CONNECTION NNN" - kills connection associated with thread NNN
    //                           and all queries in that connection
    //   "KILL NNN" - same as "KILL CONNECTION NNN"
    //   "CANCEL NNN" - kill query with ID=NNN

    // Clean query maps from expired entries
    _cleanupQueryHistory();

    ccontrol::UserQuery::Ptr uq;
    int threadId;
    QueryId queryId;
    if (ccontrol::UserQueryType::isKill(query, threadId)) {
        LOGS(_log, LOG_LVL_INFO, "KILL thread ID: " << threadId);
        lock_guard<mutex> lock(_mutex);

        // find it in the client map based in client/thread id
        ClientThreadId ctId(clientId, threadId);
        auto iter = _clientToQuery.find(ctId);
        if (iter == _clientToQuery.end()) {
            LOGS(_log, LOG_LVL_INFO, "KILL Cannot find client thread id: " << threadId);
            throw std::runtime_error("KILL Unknown thread ID: " + query);
        }
        uq = iter->second.lock();
    } else if (ccontrol::UserQueryType::isCancel(query, queryId)) {
        LOGS(_log, LOG_LVL_INFO, "KILL query ID: " << queryId);
        lock_guard<mutex> lock(_mutex);

        // find it in the client map based in client/thread id
        auto iter = _idToQuery.find(queryId);
        if (iter == _idToQuery.end()) {
            LOGS(_log, LOG_LVL_INFO, "KILL Cannot find query id: " << queryId);
            throw std::runtime_error("KILL unknown or finished query ID: " + query);
        }
        uq = iter->second.lock();
    } else {
        throw std::runtime_error("KILL failed to parse query: " + query);
    }

    // assume this cannot fail or throw
    if (uq) {
        LOGS(_log, LOG_LVL_INFO, "KILLing query: " << uq->getQueryId());
        // query killing can potentially take very long and we do now want to block
        // proxy from serving other requests so run it in a detached thread
        thread killThread([uq]() {
            uq->kill();
            LOGS(_log, LOG_LVL_INFO, "Finished KILLing query: " << uq->getQueryId());
        });
        killThread.detach();
    } else {
        LOGS(_log, LOG_LVL_INFO, "KILL query has expired/finished: " << query);
        throw std::runtime_error("KILL query has already finished: " + query);
    }
}

void Czar::_cleanupQueryHistoryLocked() {
    // _mutex must be locked

    // first cleanup client query maps from completed queries
    for (auto iter = _clientToQuery.begin(); iter != _clientToQuery.end();) {
        if (iter->second.expired()) {
            iter = _clientToQuery.erase(iter);
        } else {
            ++iter;
        }
    }
    for (auto iter = _idToQuery.begin(); iter != _idToQuery.end();) {
        if (iter->second.expired()) {
            iter = _idToQuery.erase(iter);
        } else {
            ++iter;
        }
    }
}

void Czar::_cleanupQueryHistory() {
    lock_guard<mutex> lock(_mutex);
    _cleanupQueryHistoryLocked();
}

void Czar::_updateQueryHistory(string const& clientId, int threadId, ccontrol::UserQuery::Ptr const& uq) {
    lock_guard<mutex> lock(_mutex);

    // first cleanup client query maps from completed queries
    _cleanupQueryHistoryLocked();

    // remember query (weak pointer) in case we want to kill query
    if (uq->getQueryId() != QueryId(0)) {
        _idToQuery.insert(make_pair(uq->getQueryId(), uq));
        LOGS(_log, LOG_LVL_DEBUG,
             "Remembering query ID: " << uq->getQueryId() << " (new map size: " << _idToQuery.size() << ")");
    }
    if (not clientId.empty() and threadId >= 0) {
        ClientThreadId ctId(clientId, threadId);
        _clientToQuery.insert(make_pair(ctId, uq));
        LOGS(_log, LOG_LVL_DEBUG,
             "Remembering query: (" << clientId << ", " << threadId
                                    << ") (new map size: " << _clientToQuery.size() << ")");
    }
}

void Czar::_makeAsyncResult(string const& asyncResultTable, QueryId queryId, string const& resultLoc) {
    auto sqlConn = sql::SqlConnectionFactory::make(_czarConfig->getMySqlResultConfig());
    LOGS(_log, LOG_LVL_DEBUG, "creating async result table " << asyncResultTable);

    sql::SqlErrorObject sqlErr;
    string resultLocEscaped;
    if (not sqlConn->escapeString(resultLoc, resultLocEscaped, sqlErr)) {
        SqlError exc(ERR_LOC, "Failure in escapString", sqlErr);
        LOGS(_log, LOG_LVL_ERROR, exc.message());
        throw exc;
    }

    string const createAsyncResultTmpl(
            "CREATE TABLE IF NOT EXISTS %1% "
            "(jobId BIGINT, resultLocation VARCHAR(1024))"
            "ENGINE=MEMORY;"
            "INSERT INTO %1% (jobId, resultLocation) "
            "VALUES (%2%, '%3%')");

    string query =
            (boost::format(createAsyncResultTmpl) % asyncResultTable % queryId % resultLocEscaped).str();

    if (not sqlConn->runQuery(query, sqlErr)) {
        SqlError exc(ERR_LOC, "Failure creating async result table", sqlErr);
        LOGS(_log, LOG_LVL_ERROR, exc.message());
        throw exc;
    }
}

SubmitResult Czar::getQueryInfo(QueryId queryId) const {
    string const context = "Czar::" + string(__func__) + " ";
    auto sqlConn = sql::SqlConnectionFactory::make(_czarConfig->getMySqlQmetaConfig());
    string sql =
            "SELECT "
            "qi.status,qc.czarId,qc.czar,UNIX_TIMESTAMP(qi.submitted),UNIX_TIMESTAMP(qi.completed),qi."
            "chunkCount,"
            "qi.collectedBytes,qi.collectedRows,qi.finalRows,qi.messageTable,qi.resultQuery,qi.query,"
            "TRIM(BOTH ',' FROM GROUP_CONCAT(IF(qm.severity='ERROR',qm.message,''))) "
            "FROM QInfo qi "
            "JOIN QCzar qc ON qi.czarId=qc.czarId "
            "LEFT OUTER JOIN QMessages AS qm ON qi.queryId=qm.queryId "
            "WHERE qi.queryId=" +
            to_string(queryId);
    sql::SqlResults results;
    sql::SqlErrorObject err;
    if (!sqlConn->runQuery(sql, results, err)) {
        string const msg = context +
                           "Query to find info for the user query failed, err=" + err.printErrMsg() +
                           ", sql=" + sql;
        throw runtime_error(msg);
    }

    vector<string> colStatus;
    vector<string> colCzarId;
    vector<string> colCzarType;
    vector<string> colSubmitted;
    vector<string> colCompleted;
    vector<string> colChunkCount;
    vector<string> colCollectedBytes;
    vector<string> colCollectedRows;
    vector<string> colFinalRows;
    vector<string> colMessageTable;
    vector<string> colResultQuery;
    vector<string> colQuery;
    vector<string> colError;
    if (!results.extractFirstColumns(err, colStatus, colCzarId, colCzarType, colSubmitted, colCompleted,
                                     colChunkCount, colCollectedBytes, colCollectedRows, colFinalRows,
                                     colMessageTable, colResultQuery, colQuery, colError)) {
        string const msg = context + "Failed to extract info for the user query, err=" + err.printErrMsg() +
                           ", sql=" + sql;
        throw runtime_error(msg);
    }

    if (colStatus.size() != 1) {
        string const msg = context + "Unknown user query, err=" + err.printErrMsg() + ", sql=" + sql;
        throw runtime_error(msg);
    }

    SubmitResult result;
    result.errorMessage = colError[0];
    result.resultTable = "result_" + to_string(queryId);
    result.messageTable = colMessageTable[0];
    result.resultQuery = colResultQuery[0];
    result.query = colQuery[0];
    result.queryId = queryId;
    result.status = colStatus[0];
    result.czarId = stoul(colCzarId[0]);
    result.czarType = colCzarType[0];
    result.collectedBytes = stoull(ZERO_IF_EMPTY_STR(colCollectedBytes[0]));
    result.collectedRows = stoull(ZERO_IF_EMPTY_STR(colCollectedRows[0]));
    result.finalRows = stoull(ZERO_IF_EMPTY_STR(colFinalRows[0]));

    // Pull the progress info on the ongoing query processing if this information is still available.
    // This is a transient information that is only available for queries that are still in progress.
    sql = "SELECT totalChunks,completedChunks,UNIX_TIMESTAMP(queryBegin),UNIX_TIMESTAMP(lastUpdate) FROM "
          "QProgress WHERE queryId=" +
          to_string(queryId);
    if (!sqlConn->runQuery(sql, results, err)) {
        string const msg = context +
                           "Query to find stats for the user query failed, err=" + err.printErrMsg() +
                           ", sql=" + sql;
        throw runtime_error(msg);
    }
    vector<string> colTotalChunks;
    vector<string> colCompletedChunks;
    vector<string> colQueryBeginEpoch;
    vector<string> colLastUpdateEpoch;
    if (!results.extractFirst4Columns(colTotalChunks, colCompletedChunks, colQueryBeginEpoch,
                                      colLastUpdateEpoch, err)) {
        string const msg = context + "Failed to extract stats for the user query, err=" + err.printErrMsg() +
                           ", sql=" + sql;
        throw runtime_error(msg);
    }
    switch (colTotalChunks.size()) {
        case 0:
            // No stats means the query is over. Pull the final stats from the main table.
            result.totalChunks = stoi(ZERO_IF_EMPTY_STR(colChunkCount[0]));
            result.completedChunks = result.totalChunks;
            result.queryBeginEpoch = stoi(ZERO_IF_EMPTY_STR(colSubmitted[0]));
            result.lastUpdateEpoch = stoi(ZERO_IF_EMPTY_STR(colCompleted[0]));
            break;
        case 1:
            // The query might be still in progress
            result.totalChunks = stoi(ZERO_IF_EMPTY_STR(colTotalChunks[0]));
            result.completedChunks = stoi(ZERO_IF_EMPTY_STR(colCompletedChunks[0]));
            result.queryBeginEpoch = stoi(ZERO_IF_EMPTY_STR(colQueryBeginEpoch[0]));
            result.lastUpdateEpoch = stoi(ZERO_IF_EMPTY_STR(colLastUpdateEpoch[0]));
            break;
        default:
            // Should never be here.
            string const msg = context +
                               "Inconsistent stats returned for the user query, err=" + err.printErrMsg() +
                               ", sql=" + sql;
            throw runtime_error(msg);
    }
    return result;
}

QueryId Czar::_lastQueryIdBeforeRestart() const {
    string const context = "Czar::" + string(__func__) + " ";
    auto sqlConn = sql::SqlConnectionFactory::make(_czarConfig->getMySqlQmetaConfig());
    string const sql = "SELECT MAX(queryId) FROM QInfo";
    sql::SqlResults results;
    sql::SqlErrorObject err;
    if (!sqlConn->runQuery(sql, results, err)) {
        string const msg =
                context + "Query to find the last query id failed, err=" + err.printErrMsg() + ", sql=" + sql;
        throw runtime_error(msg);
    }
    string queryIdStr;
    if (!results.extractFirstValue(queryIdStr, err)) {
        string const msg = context + "Failed to extract the last query id from the result set, err=" +
                           err.printErrMsg() + ", sql=" + sql;
        throw runtime_error(msg);
    }
    return stoull(queryIdStr);
}

void Czar::insertExecutive(QueryId qId, std::shared_ptr<qdisp::Executive> const& execPtr) {
    lock_guard<mutex> lgMap(_executiveMapMtx);
    _executiveMap[qId] = execPtr;
}

std::shared_ptr<qdisp::Executive> Czar::getExecutiveFromMap(QueryId qId) {
    lock_guard<mutex> lgMap(_executiveMapMtx);
    auto iter = _executiveMap.find(qId);
    if (iter == _executiveMap.end()) {
        return nullptr;
    }
    std::shared_ptr<qdisp::Executive> exec = iter->second.lock();
    if (exec == nullptr) {
        _executiveMap.erase(iter);
    }
    return exec;
}

std::map<QueryId, std::weak_ptr<qdisp::Executive>> Czar::getExecMapCopy() const {
    // Copy list of executives so the mutex isn't held forever.
    std::map<QueryId, std::weak_ptr<qdisp::Executive>> execMap;
    {
        lock_guard<mutex> lgMap(_executiveMapMtx);
        execMap = _executiveMap;
    }
    return execMap;
}

void Czar::killIncompleteUbjerJobsOn(std::string const& restartedWorkerId) {
    // Copy list of executives so the mutex isn't held forever.
    std::map<QueryId, std::weak_ptr<qdisp::Executive>> execMap;
    {
        lock_guard<mutex> lgMap(_executiveMapMtx);
        execMap = _executiveMap;
    }

    // For each executive, go through its list of uberjobs and cancel those jobs
    // with workerId == restartedWorkerId && <not finished>
    for (auto const& [eKey, wPtrExec] : execMap) {
        auto exec = wPtrExec.lock();
        if (exec != nullptr) {
            exec->killIncompleteUberJobsOnWorker(restartedWorkerId);
        }
    }
}

protojson::ExecutiveRespMsg::Ptr Czar::handleUberJobReadyMsg(
        std::shared_ptr<protojson::UberJobReadyMsg> const& jrMsg, string const& note) {
    auto queryId = jrMsg->queryId;
    auto czarId = jrMsg->czarId;
    auto uberJobId = jrMsg->uberJobId;

    qdisp::Executive::Ptr exec = czar::Czar::getCzar()->getExecutiveFromMap(queryId);
    if (exec == nullptr) {
        LOGS(_log, LOG_LVL_WARN,
             note << " null exec QID=" << queryId << " ujId=" << uberJobId << " cz=" << czarId);
        // This means the user query is done and the results on the worker won't be needed
        throw invalid_argument(string("HttpCzarWorkerModule::_handleJobReady No executive for qid=") +
                               to_string(queryId) + " czar=" + to_string(czarId));
    }

    qdisp::UberJob::Ptr uj = exec->findUberJob(uberJobId);
    if (uj == nullptr) {
        LOGS(_log, LOG_LVL_WARN,
             note << " null uj QID=" << queryId << " ujId=" << uberJobId << " cz=" << czarId);
        throw invalid_argument(string("HttpCzarWorkerModule::_handleJobReady No UberJob for qid=") +
                               to_string(queryId) + " ujId=" + to_string(uberJobId) +
                               " czar=" + to_string(czarId));
    }
    uj->setResultFileSize(jrMsg->fileUrlInfo.fileSize);
    exec->checkResultFileSize(jrMsg->fileUrlInfo.fileSize);

    auto importRes = uj->importResultFile(jrMsg->fileUrlInfo);
    return importRes;
}

protojson::ExecutiveRespMsg::Ptr Czar::handleUberJobReadyMsgNoThrow(
        std::shared_ptr<protojson::UberJobReadyMsg> const& jrMsg, string const& note) {
    protojson::ExecutiveRespMsg::Ptr execRespMsg;
    try {
        execRespMsg = handleUberJobReadyMsg(jrMsg, note);
    } catch (invalid_argument const& ex) {
        LOGS(_log, LOG_LVL_WARN, note << " exception: " << ex.what());
        // The message was parsed, but this UberJob is no longer needed by the czar.
        execRespMsg = protojson::ExecutiveRespMsg::create(false, true, jrMsg->queryId, jrMsg->uberJobId,
                                                          jrMsg->czarId, "uberJobEnded", ex.what());
    }
    return execRespMsg;
}

protojson::ExecutiveRespMsg::Ptr Czar::handleUberJobErrorMsg(
        std::shared_ptr<protojson::UberJobErrorMsg> const& jrMsg, string const& note) {
    auto queryId = jrMsg->queryId;
    auto czarId = jrMsg->czarId;
    auto uberJobId = jrMsg->uberJobId;
    string const idMsg =
            "qId=" + to_string(queryId) + " ujId=" + to_string(uberJobId) + " czId=" + to_string(czarId);
    auto execRespMsg = protojson::ExecutiveRespMsg::create(false, false, queryId, uberJobId, czarId);

    // Find UberJob
    qdisp::Executive::Ptr exec = czar::Czar::getCzar()->getExecutiveFromMap(queryId);
    if (exec == nullptr) {
        // exec==nullptr just means this czar no longer has any use for any data associated with this QID.
        LOGS(_log, LOG_LVL_WARN, note << " No executive for " << idMsg);
        execRespMsg->success = true;
        execRespMsg->dataObsolete = true;
        execRespMsg->errorType = "queryEnded";
        execRespMsg->note = "null Executive";
        return execRespMsg;
    }
    qdisp::UberJob::Ptr uj = exec->findUberJob(uberJobId);
    if (uj == nullptr) {
        LOGS(_log, LOG_LVL_WARN, note << " No UberJob for " << idMsg);
        execRespMsg->success = true;
        execRespMsg->dataObsolete = true;
        execRespMsg->errorType = "uberJobEnded";
        execRespMsg->note = "null UberJob";
        return execRespMsg;
    }

    uj->workerError(jrMsg->multiError, *execRespMsg);
    LOGS(_log, LOG_LVL_TRACE, __func__ << " done " << idMsg << " execRespMsg=" << *execRespMsg);
    return execRespMsg;
}

void Czar::incrCommErrCount(std::string const& type, std::string const& worker, std::string const& note) {
    LOGS(_log, LOG_LVL_WARN, "Czar::incrCommErrCount " << type << " worker=" << worker << " " << note);
    stringstream os;
    lock_guard lg(_commErrCountMtx);
    auto key = std::make_pair(type, worker);
    auto iter = _commErrCountMap.find(key);
    if (iter == _commErrCountMap.end()) {
        _commErrCountMap[key] = 1;
    } else {
        iter->second += 1;
    }
    os << "Czar::incrCommErrCount {";
    for (auto const& [key, val] : _commErrCountMap) {
        LOGS(_log, LOG_LVL_WARN, "(" << key.first << " worker=" << key.second << " count=" << val << ")");
    }
    os << "}";
    LOGS(_log, LOG_LVL_WARN, os.str());
}

}  // namespace lsst::qserv::czar
