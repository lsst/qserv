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
#include "replica/jobs/FixUpFilesJob.h"

// System headers
#include <algorithm>
#include <stdexcept>

// Qserv headers
#include "replica/config/Config.h"
#include "replica/contr/Controller.h"
#include "replica/services/ServiceProvider.h"

// LSST headers
#include "lsst/log/Log.h"

// Third party headers
#include "nlohmann/json.hpp"

using namespace std;
using namespace nlohmann;

namespace {
LOG_LOGGER _log = LOG_GET("lsst.qserv.replica.FixUpFilesJob");
}  // namespace

namespace lsst::qserv::replica {

string FixUpFilesJob::typeName() { return "FixUpFilesJob"; }

shared_ptr<FixUpFilesJob> FixUpFilesJob::create(string const& databaseFamily,
                                                shared_ptr<Controller> const& controller,
                                                string const& parentJobId, CallbackType const& onFinish,
                                                int priority) {
    return shared_ptr<FixUpFilesJob>(
            new FixUpFilesJob(databaseFamily, controller, parentJobId, onFinish, priority));
}

FixUpFilesJob::FixUpFilesJob(string const& databaseFamily, shared_ptr<Controller> const& controller,
                             string const& parentJobId, CallbackType const& onFinish, int priority)
        : Job(controller, parentJobId, "FIXUP-FILES", priority),
          _databaseFamily(databaseFamily),
          _onFinish(onFinish) {}

FixUpFilesJobResult const& FixUpFilesJob::getJobResult() const {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__);
    if (state() == State::FINISHED) return _jobResult;
    throw logic_error(typeName() + "::" + string(__func__) +
                      "  the method can't be called while the job hasn't finished");
}

list<pair<string, string>> FixUpFilesJob::extendedPersistentState() const {
    list<pair<string, string>> result;
    result.emplace_back("database_family", databaseFamily());
    return result;
}

list<pair<string, string>> FixUpFilesJob::persistentLogData() const {
    list<pair<string, string>> result;
    return result;
}

void FixUpFilesJob::startImpl(replica::Lock const& lock) {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__);

    // Launch the pre-cursor job to get chunk disposition
    bool const saveReplicInfo = true;  // this is needed for the fix-up operation
    bool const allWorkers = false;     // only consider enabled workers
    _findAllJob = FindAllJob::create(
            databaseFamily(), saveReplicInfo, allWorkers, controller(), id(),
            [self = shared_from_base<FixUpFilesJob>()](shared_ptr<FindAllJob> job) {
                self->_onPrecursorJobFinish();
            },
            priority());
    _findAllJob->start();
}

void FixUpFilesJob::cancelImpl(replica::Lock const& lock) {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__);

    // The algorithm will also clear resources taken by various
    // locally created objects.
    if (_findAllJob and (_findAllJob->state() != State::FINISHED)) {
        _findAllJob->cancel();
    }
    _findAllJob = nullptr;
}

void FixUpFilesJob::notify(replica::Lock const& lock) {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__);
    notifyDefaultImpl<FixUpFilesJob>(lock, _onFinish);
}

void FixUpFilesJob::_onPrecursorJobFinish() {
    LOGS(_log, LOG_LVL_DEBUG, context() << __func__);

    if (state() == State::FINISHED) return;
    replica::Lock lock(_mtx, context() + __func__);
    if (state() == State::FINISHED) return;

    // Proceed with the replication effort only if the precursor job has succeeded.
    if (_findAllJob->extendedState() != ExtendedState::SUCCESS) {
        finish(lock, ExtendedState::FAILED);
        return;
    }

    // Store result of the precursor job.
    _jobResult.replicaData = _findAllJob->getReplicaData();

    finish(lock, ExtendedState::SUCCESS);
}

}  // namespace lsst::qserv::replica
