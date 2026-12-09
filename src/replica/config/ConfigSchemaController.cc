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
#include "replica/config/ConfigSchemaController.h"

// System headers
#include <algorithm>
#include <thread>

// Qserv headers
#include "replica/util/Common.h"
#include "replica/util/ProtocolBuffer.h"

// Third party headers
#include "boost/asio.hpp"
#include "nlohmann/json.hpp"

using namespace std;
using json = nlohmann::json;

namespace {
unsigned int const max_listen_connections = boost::asio::socket_base::max_listen_connections;
unsigned int const num_threads = max(1U, thread::hardware_concurrency());
}  // namespace

namespace lsst::qserv::replica {

json ConfigSchemaController::_build() {
    json schema = json::object();
    for (auto const& category : {"common", "database", "registry", "security"}) {
        schema[category] = ConfigSchema::sharedSchema(category);
    }

    // Add Controller-specific parameters to the category.
    json& database = schema["database"];
    database["qserv-mysql-user"] = {
            {"description",
             "The MySQL user account of a service where Qserv 'czar' maintains its persistent state."},
            {"default", "qsmaster"}};
    database["qserv-master-tmp-dir"] = {
            {"description",
             "The temporary folder for exchanging data with the Qserv 'czar' database service."},
            {"default", "/qserv/data/ingest"}};
    database["czar-db-conn"] = {
            {"description", "A connection URL for the MySQL service of the Qserv 'czar' database."},
            {"security-context", 1},
            {"default", "mysql://qsmaster@localhost:3306/qservMeta"}};

    // This is Controller-specific category of the schema.
    schema["controller"] = json::object();
    json& controller = schema["controller"];
    controller["name"] = {
            {"description",
             "The unique name of the controller as it's seen in the service discovery Registry."},
            {"default", "master"}};
    controller["http-server-port"] = {
            {"description", "The port number for the controller's HTTP server. Must be greater than 0."},
            {"default", 25081}};
    controller["request-timeout-sec"] = {
            {"description",
             "The default timeout for completing worker requests. A value depends on"
             " a scale of catalogs served by Qserv and ingested by the Replication/Ingest system."
             " It's recommended to set this parameter to 3600 seconds or higher. The value must be"
             " greater than 0."},
            {"default", 28800}};
    controller["request-retry-interval-sec"] = {
            {"description", "The default retry timeout for network communications. Must be greater than 0."},
            {"default", 1}};
    controller["job-timeout-sec"] = {
            {"description",
             "The default timeout for completing jobs. A value depends on"
             " a scale of catalogs served by Qserv and ingested by the Replication/Ingest system."
             " Some complex jobs run on the large catalogs may take many hours."
             " It's recommended to set this parameter to 3600 seconds or higher. The value must be"
             " greater than 0."},
            {"default", 86400}};
    controller["job-heartbeat-sec"] = {
            {"description", "The heartbeat interval for jobs. A value of 0 disables heartbeats."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["num-requests-per-worker"] = {
            {"description",
             "The number of simultaneous requests to be sent to each Replication worker service."
             " For the best performance of the system, the number should match the number of"
             " the service threads at the worker. This number must be greater than 0."},
            {"default", min(8U, num_threads)}};
    controller["worker-response-size-limit"] = {
            {"description",
             "The maximum allowed size (in bytes) of the HTTP response body from each Replication worker "
             "service. It must be large enough to accommodate potentially large responses from the server."},
            {"default", 512 * 1024 * 1024}};
    controller["http-server-threads"] = {
            {"description",
             "The number of threads managed by BOOST ASIO for the HTTP server. Must be greater than 0."},
            {"default", min(8U, num_threads)}};
    controller["http-server-port"] = {
            {"description", "The port number for the controller's HTTP server. Must be greater than 0."},
            {"default", 25081}};
    controller["http-max-listen-conn"] = {
            {"description",
             "The maximum length of the queue of pending connections sent to the controller's HTTP "
             "server."
             " Must be greater than 0."},
            {"default", max_listen_connections}};
    controller["max-repl-level"] = {
            {"description",
             "The maximum replicaton level that applies to any database family. This"
             " hard limit is meant to prevent the Replication system's algorithms from utilizing too"
             " much storage. The limit is enforced at run time. The number must be greater than 0."},
            {"default", 4}};
    controller["health-probe-interval"] = {
            {"description", "The interval (seconds) between iterations of the health monitoring probes."},
            {"default", 60}};
    controller["replication-interval"] = {
            {"description",
             "The interval (seconds) between replication cycles (replica scanning, fixup, replicate, "
             "rebalance, replica purge, etc.)."},
            {"default", 60}};
    controller["czar-response-timeout"] = {
            {"description",
             "The maximum number of seconds to wait for the completion of the czar's requests."},
            {"default", 60}};
    controller["worker-response-timeout"] = {
            {"description",
             "The maximum number of seconds to wait for the completion of the worker's requests."},
            {"default", 60}};
    controller["worker-config-timeout"] = {
            {"description",
             "The maximum number of seconds to wait for the completion of the worker"
             " reconfiguration requests."},
            {"default", 600}};
    controller["worker-evict-timeout"] = {
            {"description",
             "The maximum number of seconds both the Replication and Qserv services"
             " run on the same worker node are allowed not to respond before evicting"
             " that worker from the cluster."},
            {"default", 3600}};
    controller["qserv-sync-timeout"] = {{"description",
                                         "The maximum number of seconds to wait before Qserv workers respond"
                                         " to the synchronization requests before bailing out and proceeding"
                                         " to the next step in the normal replication sequence."},
                                        {"default", 1800}};
    controller["qserv-sync-disable"] = {
            {"description", "The flag if not 0 disables replica synchroization at Qserv workers."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["qserv-sync-force"] = {
            {"description",
             "The flag which would force Qserv workers to update their list of replicas"
             " even if some of the chunk replicas were still in use by on-going queries."
             " This affect replicas to be deleted from the workers during the synchronization"
             " stages."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["chunk-map-update"] = {{"description",
                                       "The flag if not 0 would result in updating the chunk disposition map"
                                       " in Qserv's QMeta database."},
                                      {"empty-allowed", 1},
                                      {"default", 1}};
    controller["purge-excess-replicas"] = {
            {"description",
             "The flag if not 0 would result in purging excess replicas of the chunks"
             " where the number of replicas exceeds the required replication level."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["enable-replica-rebalance"] = {
            {"description", "The flag if not 0 would enable the replica rebalancing mechanism."},
            {"empty-allowed", 1},
            {"default", 1}};
    controller["permanent-worker-delete"] = {
            {"description",
             "The flag if not 0 would result in permanently removing the evicted workers"
             " from the configuration of the Replication system. Please, use this option"
             " with caution as it will result in losing all records associated with the"
             " deleted workers."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["http-root"] = {{"description",
                                "The root directory (if any) for the controller's HTTP server. If specified,"
                                " the directory must exist and be accessible by the Controller's process."},
                               {"empty-allowed", 1},
                               {"default", "/usr/local/qserv/www/"}};
    controller["worker-evict-priority-level"] = {
            {"description",
             "The priority level of the worker eviction task that is run to compensate for"
             " the missing chunk replicas should be a worker became offline for an extended"
             " period of time."},
            {"empty-allowed", 1},
            {"default", PRIORITY_VERY_HIGH}};
    controller["health-monitor-priority-level"] = {
            {"description", "The priority level of the Cluster Health Monitoring task."},
            {"empty-allowed", 1},
            {"default", PRIORITY_VERY_HIGH}};
    controller["ingest-priority-level"] = {
            {"description", "The priority level of the time-critical catalog ingest activities."},
            {"empty-allowed", 1},
            {"default", PRIORITY_HIGH}};
    controller["catalog-management-priority-level"] = {
            {"description",
             "The priority level of the routine catalog management activities, such as scanning"
             " and recording replica dispositions, fixing up missing replicas, etc."},
            {"empty-allowed", 1},
            {"default", PRIORITY_LOW}};
    controller["auto-register-workers"] = {
            {"description",
             "Automatically scale a collection of workers by registering new workers reported by the "
             "Registry"
             " service. If the flag is set to 0 then new workers will be ignored."},
            {"empty-allowed", 1},
            {"default", 0}};
    controller["auto-register-czars"] = {
            {"description",
             "Automatically scale a collection of Czars by registering new Czars reported by the "
             "Registry"
             " service. If the flag is set to 0 then new Czars will be ignored."},
            {"empty-allowed", 1},
            {"default", 1}};
    controller["ingest-job-monitor-ival-sec"] = {
            {"description",
             "An interval (seconds) for monitoring progress of jobs submitted by the Controller during"
             " asynchronous ingest operations."},
            {"default", 60}};
    controller["num-director-index-connections"] = {
            {"description",
             "The number of the MySQL connection to the Qserv 'czar's database in the connection pool "
             "that"
             " is used by the 'director' index builder job. If using the InnoDB storage engine for"
             " the 'director' index table, a value of this parameter should be set to 2,"
             " which would allow the second MySQL thread to prepare data while the first thread"
             " is loading data into the table. Setting the parameter to some large number won't"
             " yield any benefits in terms of the overall performance of the index ingest. This"
             " will just result in the useless increase in the CPU time consumed by MySQL."},
            {"default", 2}};
    controller["director-index-charset-name"] = {
            {"description",
             "The name of the default character set for ingesting contributions into the"
             " director index tables. The name can be any valid character set recognized by"
             " the MySQL server."},
            {"default", "latin1"}};
    controller["director-index-engine"] = {
            {"description", "The default MySQL engine of the 'director' index tables."},
            {"default", "InnoDB"}};
    controller["create-folders"] = {
            {"description",
             "The flag (if it's not 0) tells the Controller to create missing folders used"
             " by the Controller. It's suggested to disable this feature in the production deployments"
             " of the Replication/Ingest system."},
            {"empty-allowed", 1},
            {"default", 1}};
    controller["ingest-grant-access"] = {
            {"description",
             "The optional collection of the DNS names and/or IP addresses allowed to access databases"
             " ingested into Qserv workers. The Ingest system will grant access to these DNS names"
             " during the database publish time. The privileges will be revoked when the database is"
             " deleted. Entries should be comma-separated. For example: localhost,127.0.0.1"},
            {"empty-allowed", 1},
            {"default", string()}};

    // This is Controller-specific category of the schema.
    schema["xrootd"] = json::object();
    json& xrootd = schema["xrootd"];
    xrootd["auto-notify"] = {{"description", "Automatically notify Qserv on changes in replica disposition."},
                             {"empty-allowed", 1},
                             {"default", 1}};
    xrootd["request-timeout-sec"] = {
            {"description", "The default timeout for communications with Qserv over XRootD/SSI."},
            {"default", 1800}};

    xrootd["host"] = {{"description",
                       "The service location (the host name or an IP address) of XRootD/SSI for"
                       " communications with Qserv."},
                      {"default", "localhost"}};
    xrootd["port"] = {
            {"description", "A port number for the XRootD/SSI service needed for communications with Qserv."},
            {"default", 1094}};
    xrootd["allow-reconnect"] = {
            {"description",
             "XRootD/SSI connection handling mode. Set 0 to disable automatic reconnects."
             " Any other number would allow reconnects."},
            {"empty-allowed", 1},
            {"default", 1}};
    xrootd["reconnect-timeout"] = {
            {"description",
             "The default value limiting a duration of time for making automatic"
             " reconnects to the XRootD/SSI services before failing and reporting error"
             " (if the server is not up, or if it's not reachable for some reason)"},
            {"default", 3600}};

    return schema;
}

ConfigSchemaController::ConfigSchemaController() : ConfigSchema(ConfigSchemaController::_build()) {}

}  // namespace lsst::qserv::replica
