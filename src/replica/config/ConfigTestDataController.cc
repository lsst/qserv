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
#include "replica/config/ConfigTestDataController.h"

using namespace std;
using json = nlohmann::json;

namespace lsst::qserv::replica {

map<string, set<string>> ConfigTestDataController::parameters() {
    return map<string, set<string>>(
            {{"common", {"asio-num-threads", "request-buf-size-bytes"}},
             {"security", {"auth-key", "admin-auth-key", "http-user", "http-password", "instance-id"}},
             {"registry", {"host", "port", "heartbeat-ival-sec"}},
             {"controller",
              {"name",
               "http-server-port",
               "http-max-listen-conn",
               "http-server-threads",
               "request-timeout-sec",
               "request-retry-interval-sec",
               "job-timeout-sec",
               "job-heartbeat-sec",
               "num-requests-per-worker",
               "worker-response-size-limit",
               "max-repl-level",
               "health-probe-interval",
               "replication-interval",
               "czar-response-timeout",
               "worker-response-timeout",
               "worker-config-timeout",
               "worker-evict-timeout",
               "qserv-sync-timeout",
               "qserv-sync-disable",
               "qserv-sync-force",
               "chunk-map-update",
               "purge-excess-replicas",
               "enable-replica-rebalance",
               "permanent-worker-delete",
               "http-root",
               "worker-evict-priority-level",
               "health-monitor-priority-level",
               "ingest-priority-level",
               "catalog-management-priority-level",
               "auto-register-workers",
               "auto-register-czars",
               "ingest-job-monitor-ival-sec",
               "num-director-index-connections",
               "director-index-charset-name",
               "director-index-engine",
               "create-folders",
               "ingest-grant-access"}},
             {"database",
              {"allow-reconnect", "connect-timeout-sec", "max-reconnects", "schema-upgrade-wait",
               "schema-upgrade-wait-timeout", "services-pool-size", "qserv-mysql-user",
               "qserv-master-tmp-dir", "repl-db-conn", "czar-db-conn"}},
             {"xrootd",
              {"auto-notify", "request-timeout-sec", "host", "port", "allow-reconnect",
               "reconnect-timeout"}}});
}

json ConfigTestDataController::data() {
    json obj;
    json& generalObj = obj["general"];
    generalObj["common"] = json::object({{"asio-num-threads", 2}, {"request-buf-size-bytes", 8192}});
    generalObj["security"] = json::object({{"auth-key", "key1"},
                                           {"admin-auth-key", "key2"},
                                           {"http-user", "qsreplica"},
                                           {"http-password", "CHANGEME"},
                                           {"instance-id", "qserv-1"}});
    generalObj["registry"] =
            json::object({{"host", "127.0.0.1"}, {"port", 8081}, {"heartbeat-ival-sec", 10}});
    generalObj["controller"] = json::object({{"name", "test-master"},
                                             {"http-server-port", 8080},
                                             {"http-max-listen-conn", 256},
                                             {"http-server-threads", 3},
                                             {"request-timeout-sec", 100},
                                             {"request-retry-interval-sec", 1},
                                             {"job-timeout-sec", 200},
                                             {"job-heartbeat-sec", 300},
                                             {"num-requests-per-worker", 1},
                                             {"worker-response-size-limit", 1024},
                                             {"max-repl-level", 2},
                                             {"health-probe-interval", 10},
                                             {"replication-interval", 120},
                                             {"czar-response-timeout", 180},
                                             {"worker-response-timeout", 240},
                                             {"worker-config-timeout", 360},
                                             {"worker-evict-timeout", 720},
                                             {"qserv-sync-timeout", 1440},
                                             {"qserv-sync-disable", 1},
                                             {"qserv-sync-force", 1},
                                             {"purge-excess-replicas", 1},
                                             {"enable-replica-rebalance", 1},
                                             {"chunk-map-update", 1},
                                             {"permanent-worker-delete", 1},
                                             {"http-root", "/tmp/http"},
                                             {"worker-evict-priority-level", 1},
                                             {"health-monitor-priority-level", 2},
                                             {"ingest-priority-level", 3},
                                             {"catalog-management-priority-level", 4},
                                             {"auto-register-workers", 1},
                                             {"auto-register-czars", 0},
                                             {"ingest-job-monitor-ival-sec", 5},
                                             {"num-director-index-connections", 6},
                                             {"director-index-engine", "MyISAM"},
                                             {"create-folders", 1},
                                             {"ingest-grant-access", "localhost,127.0.0.1"}});
    generalObj["database"] = json::object({{"allow-reconnect", 1},
                                           {"connect-timeout-sec", 30},
                                           {"max-reconnects", 3},
                                           {"schema-upgrade-wait", 1},
                                           {"schema-upgrade-wait-timeout", 10},
                                           {"qserv-mysql-user", "qsmaster"},
                                           {"services-pool-size", 2},
                                           {"qserv-master-tmp-dir", "/qserv/data/ingest"},
                                           {"repl-db-conn", "mysql://qsreplica@host-A:13306/qservReplica"},
                                           {"czar-db-conn", "mysql://qsmaster@host-B:3306/qservMeta"}});
    generalObj["xrootd"] = json::object({{"auto-notify", 0},
                                         {"host", "localhost"},
                                         {"port", 1104},
                                         {"request-timeout-sec", 400},
                                         {"allow-reconnect", 0},
                                         {"reconnect-timeout", 500}});

    obj["workers"] = json::array();
    {
        // A configuration of this worker is complete as it has all required
        // parameters.
        json worker = json::object({{"name", "worker-A"},
                                    {"is-enabled", 1},
                                    {"is-read-only", 0},
                                    {"http-svc-host", {{"addr", "127.0.0.1"}, {"name", "host-A"}}},
                                    {"http-svc-port", 56001},
                                    {"fs-host", {{"addr", "127.0.0.1"}, {"name", "host-A"}}},
                                    {"fs-port", 52001},
                                    {"data-dir", "/data/A"},
                                    {"exporter-host", {{"addr", "127.0.0.1"}, {"name", "host-A"}}},
                                    {"exporter-port", 53003},
                                    {"exporter-tmp-dir", "/tmp/export/A"},
                                    {"http-loader-host", {{"addr", "127.0.0.1"}, {"name", "host-A"}}},
                                    {"http-loader-port", 53004},
                                    {"http-loader-tmp-dir", "/tmp/http/A"}});
        worker["qserv-worker"]["host"] = json::object({{"addr", "127.0.0.1"}, {"name", "host-A"}});
        worker["qserv-worker"]["management-port"] = 53004;
        worker["qserv-worker"]["data-port"] = 53005;
        obj["workers"].push_back(worker);
    }
    {
        // This configuration is incomplete. An assumption is that the corresponding
        // defaults will be loaded when the Config class will be processing
        // this definition.
        json worker = json::object({{"name", "worker-B"},
                                    {"is-enabled", 1},
                                    {"is-read-only", 1},
                                    {"http-svc-host", {{"addr", "168.1.1.1"}, {"name", "host-B"}}},
                                    {"fs-host", {{"addr", "168.1.1.1"}, {"name", "host-B"}}},
                                    {"data-dir", "/data/B"},
                                    {"exporter-host", {{"addr", "168.1.1.1"}, {"name", "host-B"}}},
                                    {"http-loader-host", {{"addr", "168.1.1.1"}, {"name", "host-B"}}}});
        worker["qserv-worker"]["host"] = json::object({{"addr", "168.1.1.1"}, {"name", "host-B"}});
        worker["qserv-worker"]["management-port"] = 53004;
        worker["qserv-worker"]["data-port"] = 53005;
        obj["workers"].push_back(worker);
    }
    {
        // This configuration is incomplete. An assumption is that the corresponding
        // defaults will be loaded when the Config class will be processing
        // this definition.
        json worker = json::object({{"name", "worker-C"},
                                    {"is-enabled", 0},
                                    {"is-read-only", 0},
                                    {"http-svc-host", {{"addr", "168.1.1.7"}, {"name", "host-C7"}}},
                                    {"fs-host", {{"addr", "168.1.1.2"}, {"name", "host-C2"}}},
                                    {"exporter-host", {{"addr", "168.1.1.4"}, {"name", "host-C4"}}},
                                    {"http-loader-host", {{"addr", "168.1.1.5"}, {"name", "host-C5"}}}});
        worker["qserv-worker"]["host"] = json::object({{"addr", "168.1.1.6"}, {"name", "host-C6"}});
        worker["qserv-worker"]["management-port"] = 53004;
        worker["qserv-worker"]["data-port"] = 53005;
        obj["workers"].push_back(worker);
    }
    obj["database_families"] = json::array();
    {
        json family = json::object({{"name", "production"},
                                    {"min_replication_level", 1},
                                    {"num_stripes", 11},
                                    {"num_sub_stripes", 12},
                                    {"overlap", 0.01667}});
        obj["database_families"].push_back(family);
    }
    {
        json family = json::object({{"name", "test"},
                                    {"min_replication_level", 2},
                                    {"num_stripes", 14},
                                    {"num_sub_stripes", 15},
                                    {"overlap", 0.001}});
        obj["database_families"].push_back(family);
    }
    obj["databases"] = json::array();
    {
        json database = json::object({{"database", "db1"},
                                      {"family_name", "production"},
                                      {"is_published", 1},
                                      {"create_time", 10},
                                      {"publish_time", 11},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table11"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 1},
                                       {"director_table", ""},
                                       {"director_key", "id11"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl11"},
                                       {"longitude_key", "ra11"},
                                       {"is_published", 1},
                                       {"create_time", 110},
                                       {"publish_time", 111},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id11"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl11"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra11"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable11"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 1},
                                       {"create_time", 120},
                                       {"publish_time", 121}});
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    {
        json database = json::object({{"database", "db2"},
                                      {"family_name", "production"},
                                      {"is_published", 1},
                                      {"create_time", 20},
                                      {"publish_time", 21},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table21"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", ""},
                                       {"director_key", "id21"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 0},
                                       {"charset_name", "latin1"},
                                       {"collation_name", "latin1_swedish_ci"},
                                       {"latitude_key", "decl21"},
                                       {"longitude_key", "ra21"},
                                       {"is_published", 1},
                                       {"create_time", 210},
                                       {"publish_time", 211},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id21"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl21"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra21"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "Table22"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", "Table21"},
                                       {"director_key", "id22"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", "utf8mb4"},
                                       {"collation_name", "utf8mb4_general_ci"},
                                       {"latitude_key", "decl22"},
                                       {"longitude_key", "ra22"},
                                       {"is_published", 1},
                                       {"create_time", 220},
                                       {"publish_time", 221},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id22"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl22"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra22"}, {"type", "DOUBLE NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable21"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 1},
                                       {"create_time", 2210},
                                       {"publish_time", 2211}});
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable22"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 1},
                                       {"create_time", 2220},
                                       {"publish_time", 2221}});
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    {
        json database = json::object({{"database", "db3"},
                                      {"family_name", "production"},
                                      {"is_published", 1},
                                      {"create_time", 30},
                                      {"publish_time", 31},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table31"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", ""},
                                       {"director_key", "id31"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl31"},
                                       {"longitude_key", "ra31"},
                                       {"is_published", 1},
                                       {"create_time", 310},
                                       {"publish_time", 311},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id31"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl31"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra31"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "Table32"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", "Table31"},
                                       {"director_key", "id32"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl32"},
                                       {"longitude_key", "ra32"},
                                       {"is_published", 1},
                                       {"create_time", 320},
                                       {"publish_time", 321},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id32"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl32"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra32"}, {"type", "DOUBLE NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "Table33"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", "Table31"},
                                       {"director_key", "id33"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", ""},
                                       {"longitude_key", ""},
                                       {"is_published", 1},
                                       {"create_time", 330},
                                       {"publish_time", 331},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id33"}, {"type", "BIGINT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable31"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 1},
                                       {"create_time", 3310},
                                       {"publish_time", 3311}});
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable32"},
                                       {"persist_sub_chunks", 0},
                                       {"is_partitioned", 0},
                                       {"is_published", 1},
                                       {"create_time", 3320},
                                       {"publish_time", 3321}});
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable33"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 0},
                                       {"create_time", 3330},
                                       {"publish_time", 0}});
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    {
        json database = json::object({{"database", "db4"},
                                      {"family_name", "test"},
                                      {"is_published", 1},
                                      {"create_time", 40},
                                      {"publish_time", 41},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table41"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 1},
                                       {"director_table", ""},
                                       {"director_key", "id41"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl41"},
                                       {"longitude_key", "ra41"},
                                       {"is_published", 1},
                                       {"create_time", 410},
                                       {"publish_time", 411},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id41"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl41"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra41"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "Table42"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", ""},
                                       {"director_key", "id42"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl42"},
                                       {"longitude_key", "ra42"},
                                       {"is_published", 1},
                                       {"create_time", 420},
                                       {"publish_time", 421},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id42"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl42"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra42"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "RefMatch43"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 1},
                                       {"director_table", "Table41"},
                                       {"director_key", "Table41_id"},
                                       {"director_table2", "Table42"},
                                       {"director_key2", "Table42_id"},
                                       {"flag", "flag"},
                                       {"ang_sep", 0.01},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", ""},
                                       {"longitude_key", ""},
                                       {"is_published", 0},
                                       {"create_time", 430},
                                       {"publish_time", 0},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "Table41_id"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "Table42_id"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "flag"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "RefMatch44"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", "db2.Table21"},
                                       {"director_key", "Table21_id"},
                                       {"director_table2", "db3.Table31"},
                                       {"director_key2", "Table31_id"},
                                       {"flag", "flag"},
                                       {"ang_sep", 0.01667},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", ""},
                                       {"longitude_key", ""},
                                       {"is_published", 0},
                                       {"create_time", 440},
                                       {"publish_time", 0},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "Table21_id"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "Table31_id"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "flag"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    {
        json database = json::object({{"database", "db5"},
                                      {"family_name", "test"},
                                      {"is_published", 1},
                                      {"create_time", 50},
                                      {"publish_time", 51},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table51"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 1},
                                       {"director_table", ""},
                                       {"director_key", "id51"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl51"},
                                       {"longitude_key", "ra51"},
                                       {"is_published", 1},
                                       {"create_time", 510},
                                       {"publish_time", 511},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id51"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl51"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra51"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    {
        json database = json::object({{"database", "db6"},
                                      {"family_name", "test"},
                                      {"is_published", 0},
                                      {"create_time", 60},
                                      {"publish_time", 0},
                                      {"tables", json::array()}});
        {
            json table = json::object({{"name", "Table61"},
                                       {"is_partitioned", 1},
                                       {"persist_sub_chunks", 0},
                                       {"director_table", ""},
                                       {"director_key", "id61"},
                                       {"director_table2", ""},
                                       {"director_key2", ""},
                                       {"flag", ""},
                                       {"ang_sep", 0.0},
                                       {"unique_primary_key", 1},
                                       {"charset_name", ""},
                                       {"collation_name", ""},
                                       {"latitude_key", "decl61"},
                                       {"longitude_key", "ra61"},
                                       {"is_published", 0},
                                       {"create_time", 610},
                                       {"publish_time", 0},
                                       {"columns", json::array()}});
            json& columns = table["columns"];
            columns.push_back(json::object({{"name", "id61"}, {"type", "BIGINT NOT NULL"}}));
            columns.push_back(json::object({{"name", "decl61"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "ra61"}, {"type", "DOUBLE NOT NULL"}}));
            columns.push_back(json::object({{"name", "subChunkId"}, {"type", "INT NOT NULL"}}));
            database["tables"].push_back(table);
        }
        {
            json table = json::object({{"name", "MetaTable61"},
                                       {"is_partitioned", 0},
                                       {"persist_sub_chunks", 0},
                                       {"is_published", 1},
                                       {"create_time", 6610},
                                       {"publish_time", 6611}});
            database["tables"].push_back(table);
        }
        obj["databases"].push_back(database);
    }
    obj["czars"] = json::array();
    {
        json czar = json::object({{"name", "default"},
                                  {"id", 123},
                                  {"host", {{"addr", "127.0.0.1"}, {"name", "host-A"}}},
                                  {"port", 59001}});
        obj["czars"].push_back(czar);
    }
    return obj;
}

}  // namespace lsst::qserv::replica
