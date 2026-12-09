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
#include "replica/jobs/SqlRevokeAccessJob.h"

// System headers
#include <algorithm>
#include <stdexcept>

// Qserv headers
#include "replica/config/Config.h"
#include "replica/requests/http/HttpSqlRevokeAccessRequest.h"
#include "replica/services/ServiceProvider.h"
#include "util/String.h"

// LSST headers
#include "lsst/log/Log.h"

using namespace std;

namespace {
LOG_LOGGER _log = LOG_GET("lsst.qserv.replica.SqlRevokeAccessJob");
uint64_t const MAX_ROWS_UNLIMITED = 0;
}  // namespace

namespace lsst::qserv::replica {

string SqlRevokeAccessJob::typeName() { return "SqlRevokeAccessJob"; }

shared_ptr<SqlRevokeAccessJob> SqlRevokeAccessJob::create(string const& database, string const& user,
                                                          vector<string> const& hosts, bool allWorkers,
                                                          shared_ptr<Controller> const& controller,
                                                          string const& parentJobId,
                                                          CallbackType const& onFinish, int priority) {
    return shared_ptr<SqlRevokeAccessJob>(new SqlRevokeAccessJob(
            database, user, hosts, allWorkers, controller, parentJobId, onFinish, priority));
}

SqlRevokeAccessJob::SqlRevokeAccessJob(string const& database, string const& user,
                                       vector<string> const& hosts, bool allWorkers,
                                       shared_ptr<Controller> const& controller, string const& parentJobId,
                                       CallbackType const& onFinish, int priority)
        : SqlJob(::MAX_ROWS_UNLIMITED, allWorkers, controller, parentJobId, "SQL_REVOKE_ACCESS", priority),
          _database(database),
          _user(user),
          _hosts(hosts),
          _onFinish(onFinish) {}

list<pair<string, string>> SqlRevokeAccessJob::extendedPersistentState() const {
    list<pair<string, string>> result;
    result.emplace_back("database", database());
    result.emplace_back("user", user());
    result.emplace_back("all_workers", bool2str(allWorkers()));
    result.emplace_back("hosts", util::String::toString(hosts()));
    return result;
}

list<shared_ptr<HttpSqlRequest>> SqlRevokeAccessJob::launchRequests(replica::Lock const& lock,
                                                                    string const& worker,
                                                                    size_t maxRequestsPerWorker) {
    list<shared_ptr<HttpSqlRequest>> requests;

    // Launch exactly one request per worker unless it was already launched earlier
    if (!_workers.count(worker) && maxRequestsPerWorker != 0) {
        bool const keepTracking = true;
        requests.push_back(HttpSqlRevokeAccessRequest::createAndStart(
                controller(), worker, database(), user(), hosts(),
                [self = shared_from_base<SqlRevokeAccessJob>()](
                        shared_ptr<HttpSqlRevokeAccessRequest> const& request) {
                    self->onRequestFinish(request);
                },
                priority(), keepTracking, id()));
        _workers.insert(worker);
    }
    return requests;
}

void SqlRevokeAccessJob::notify(replica::Lock const& lock) {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__ << "[" << typeName() << "]");
    notifyDefaultImpl<SqlRevokeAccessJob>(lock, _onFinish);
}

}  // namespace lsst::qserv::replica
