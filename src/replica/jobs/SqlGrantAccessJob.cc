/*
 * LSST Data Management System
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
 * see <http://www.lsstcorp.org/LegalNotices/>.
 */

// Class header
#include "replica/jobs/SqlGrantAccessJob.h"

// System headers
#include <algorithm>
#include <stdexcept>

// Qserv headers
#include "replica/config/Config.h"
#ifdef QSERV_REPLICA_PROTOCOL_HTTP
#include "replica/requests/http/HttpSqlGrantAccessRequest.h"
#else
#include "replica/requests/SqlGrantAccessRequest.h"
#endif
#include "replica/services/ServiceProvider.h"
#include "util/String.h"

// LSST headers
#include "lsst/log/Log.h"

using namespace std;

namespace {
LOG_LOGGER _log = LOG_GET("lsst.qserv.replica.SqlGrantAccessJob");
uint64_t const MAX_ROWS_UNLIMITED = 0;
}  // namespace

namespace lsst::qserv::replica {

string SqlGrantAccessJob::typeName() { return "SqlGrantAccessJob"; }

shared_ptr<SqlGrantAccessJob> SqlGrantAccessJob::create(string const& database, string const& user,
                                                        vector<string> const& hosts, bool allWorkers,
                                                        shared_ptr<Controller> const& controller,
                                                        string const& parentJobId,
                                                        CallbackType const& onFinish, int priority) {
    return shared_ptr<SqlGrantAccessJob>(new SqlGrantAccessJob(database, user, hosts, allWorkers, controller,
                                                               parentJobId, onFinish, priority));
}

SqlGrantAccessJob::SqlGrantAccessJob(string const& database, string const& user, vector<string> const& hosts,
                                     bool allWorkers, shared_ptr<Controller> const& controller,
                                     string const& parentJobId, CallbackType const& onFinish, int priority)
        : SqlJob(::MAX_ROWS_UNLIMITED, allWorkers, controller, parentJobId, "SQL_GRANT_ACCESS", priority),
          _database(database),
          _user(user),
          _hosts(hosts),
          _onFinish(onFinish) {}

list<pair<string, string>> SqlGrantAccessJob::extendedPersistentState() const {
    list<pair<string, string>> result;
    result.emplace_back("database", database());
    result.emplace_back("user", user());
    result.emplace_back("all_workers", bool2str(allWorkers()));
    result.emplace_back("hosts", util::String::toString(hosts()));
    return result;
}

#ifdef QSERV_REPLICA_PROTOCOL_HTTP
list<shared_ptr<HttpSqlRequest>> SqlGrantAccessJob::launchRequests(replica::Lock const& lock,
                                                                   string const& worker,
                                                                   size_t maxRequestsPerWorker) {
    list<shared_ptr<HttpSqlRequest>> requests;
#else
list<shared_ptr<SqlRequest>> SqlGrantAccessJob::launchRequests(replica::Lock const& lock,
                                                               string const& worker,
                                                               size_t maxRequestsPerWorker) {
    list<shared_ptr<SqlRequest>> requests;
#endif
    // Launch exactly one request per worker unless it was already launched earlier
    if (!_workers.count(worker) && maxRequestsPerWorker != 0) {
        bool const keepTracking = true;
#ifdef QSERV_REPLICA_PROTOCOL_HTTP
        requests.push_back(HttpSqlGrantAccessRequest::createAndStart(
                controller(), worker, database(), user(), hosts(),
                [self = shared_from_base<SqlGrantAccessJob>()](
                        shared_ptr<HttpSqlGrantAccessRequest> const& request) {
                    self->onRequestFinish(request);
                },
                priority(), keepTracking, id()));
#else
        requests.push_back(SqlGrantAccessRequest::createAndStart(
                controller(), worker, database(), user(),
                [self = shared_from_base<SqlGrantAccessJob>()](
                        shared_ptr<SqlGrantAccessRequest> const& request) { self->onRequestFinish(request); },
                priority(), keepTracking, id()));
#endif
        _workers.insert(worker);
    }
    return requests;
}

void SqlGrantAccessJob::notify(replica::Lock const& lock) {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__ << "[" << typeName() << "]");
    notifyDefaultImpl<SqlGrantAccessJob>(lock, _onFinish);
}

}  // namespace lsst::qserv::replica
