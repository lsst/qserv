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
#include "replica/apps/FixUpFilesApp.h"

// System headers
#include <iostream>
#include <stdexcept>

// Qserv headers
#include "replica/config/Config.h"
#include "replica/config/ConfigSchemaController.h"
#include "replica/contr/Controller.h"
#include "replica/jobs/FixUpFilesJob.h"
#include "replica/util/Common.h"

// LSST headers
#include "lsst/log/Log.h"

using namespace std;

namespace {

LOG_LOGGER _log = LOG_GET("lsst.qserv.replica.FixUpFilesApp");

string const description =
        "This application is the one-job Replication Controller which has"
        " a built-in mechanism to fix inconsistencies in the worker tables.";

bool const enableServiceProvider = true;

}  // namespace

namespace lsst::qserv::replica {

shared_ptr<FixUpFilesApp> FixUpFilesApp::create(int argc, char* argv[]) {
    return shared_ptr<FixUpFilesApp>(new FixUpFilesApp(argc, argv));
}

FixUpFilesApp::FixUpFilesApp(int argc, char* argv[])
        : Application(argc, argv, ::description, ::enableServiceProvider, ConfigSchemaController()) {}

int FixUpFilesApp::runImpl() {
    auto const controller = Controller::create(serviceProvider());
    string const databaseFamilyName = "production";
    string const noParentJobId;
    FixUpFilesJob::CallbackType const onFinish = nullptr;
    auto const job =
            FixUpFilesJob::create(databaseFamilyName, controller, noParentJobId, onFinish, PRIORITY_NORMAL);
    job->start();
    job->wait();
    int returnStatus = 0;
    if (job->extendedState() != Job::ExtendedState::SUCCESS) {
        LOGS(_log, LOG_LVL_ERROR,
             "FixUpFilesJob failed with extended state: " << Job::state2string(job->extendedState()));
        returnStatus = 1;
    } else {
        LOGS(_log, LOG_LVL_INFO, "FixUpFilesJob completed successfully.");
        FindAllJobResult const& replicaData = job->getJobResult().replicaData;
        for (auto const& [workerName, success] : replicaData.workers) {
            cout << "Worker: " << workerName << ", Success: " << success << endl;
        }
        for (auto const& replicaInfoColl : replicaData.replicas) {
            for (auto const& replicaInfo : replicaInfoColl) {
                if (replicaInfo.database() != "dp2_01") continue;
                cout << "Worker: " << replicaInfo.worker() << ", Chunk: " << replicaInfo.chunk()
                     << ", Status: " << ReplicaInfo::status2string(replicaInfo.status())
                     << ", Files: " << replicaInfo.fileInfo().size() << endl;
            }
        }
    }
    controller->stop();
    return returnStatus;
}

}  // namespace lsst::qserv::replica
