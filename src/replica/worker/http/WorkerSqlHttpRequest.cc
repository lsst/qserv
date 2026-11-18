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
#include "replica/worker/http/WorkerSqlHttpRequest.h"

// System headers
#include <stdexcept>
#include <utility>

// Qserv headers
#include "global/constants.h"
#include "replica/proto/Protocol.h"
#include "replica/config/Config.h"
#include "replica/config/ConfigDatabase.h"
#include "replica/config/ConfigDatabaseFamily.h"
#include "replica/mysql/DatabaseMySQLUtils.h"
#include "replica/services/ServiceProvider.h"
#include "replica/util/ChunkedTable.h"
#include "replica/util/Performance.h"
#include "replica/util/Mutex.h"

// LSST headers
#include "lsst/log/Log.h"
#include "lsst/sphgeom/Chunker.h"

using namespace std;
using json = nlohmann::json;

#define CONTEXT context("WorkerSqlHttpRequest", __func__)

namespace {

LOG_LOGGER _log = LOG_GET("lsst.qserv.replica.WorkerSqlHttpRequest");

}  // namespace

namespace lsst::qserv::replica {

using namespace database::mysql;

shared_ptr<WorkerSqlHttpRequest> WorkerSqlHttpRequest::create(
        shared_ptr<ServiceProvider> const& serviceProvider, string const& worker,
        protocol::QueuedRequestHdr const& hdr, protocol::RequestParams const& params,
        ExpirationCallbackType const& onExpired) {
    auto ptr = shared_ptr<WorkerSqlHttpRequest>(
            new WorkerSqlHttpRequest(serviceProvider, worker, hdr, params, onExpired));
    ptr->init();
    return ptr;
}

WorkerSqlHttpRequest::WorkerSqlHttpRequest(shared_ptr<ServiceProvider> const& serviceProvider,
                                           string const& worker, protocol::QueuedRequestHdr const& hdr,
                                           protocol::RequestParams const& params,
                                           ExpirationCallbackType const& onExpired)
        : WorkerHttpRequest(serviceProvider, worker, "SQL_" + params.requiredString("sql_request_type"), hdr,
                            params, onExpired),
          _resultSets(json::array()) {
    // Parse the mandatory parameters which are common for all SQL request types.
    _sqlRequestType = protocol::toSqlRequestType(params.requiredString("sql_request_type"));
    _databaseName = params.requiredString("database");
    _maxRows = params.optionalUInt32("max_rows", 0);
    _batchMode = params.requiredBool("batch_mode");
    _binaryEncodingMode = http::parseBinaryEncoding(params.optionalString("binary_encoding", "hex"));

    // Parse the request-specific parameters.
    switch (_sqlRequestType) {
        case protocol::SqlRequestType::QUERY:
            _query = params.requiredString("query");
            _user = params.optionalString("user");
            _password = params.optionalString("password");
            break;
        case protocol::SqlRequestType::CREATE_DATABASE:
            _ifNotExists = params.optionalBool("if_not_exists", _ifNotExists);
            break;
        case protocol::SqlRequestType::DROP_DATABASE:
            _ifExists = params.optionalBool("if_exists", _ifExists);
            break;
        case protocol::SqlRequestType::CREATE_TABLE:
            _tables = _getTables(params, _batchMode);
            _engine = params.requiredString("engine");
            _comment = params.requiredString("comment");
            _charsetName = params.requiredString("charset_name");
            _collationName = params.requiredString("collation_name");
            _columns = replica::parseSqlColumns(params.requiredVec("columns"));
            _partitionByColumn = params.requiredString("partition_by_column");
            _ifNotExists = params.optionalBool("if_not_exists", _ifNotExists);
            break;
        case protocol::SqlRequestType::DROP_TABLE:
            _tables = _getTables(params, _batchMode);
            _ifExists = params.optionalBool("if_exists", _ifExists);
            break;
        case protocol::SqlRequestType::REMOVE_TABLE_PARTITIONING:
            _tables = _getTables(params, _batchMode);
            break;
        case protocol::SqlRequestType::DROP_TABLE_PARTITION:
            _tables = _getTables(params, _batchMode);
            _transactionId = params.requiredUInt32("transaction_id");
            _ifExists = params.optionalBool("if_exists", _ifExists);
            break;
        case protocol::SqlRequestType::CREATE_TABLE_INDEX:
            _tables = _getTables(params, _batchMode);
            _index = SqlIndexDef(params.requiredObj("index"));
            _ifNotExists = params.optionalBool("if_not_exists", _ifNotExists);
            break;
        case protocol::SqlRequestType::GET_TABLE_INDEX:
            _tables = _getTables(params, _batchMode);
            break;
        case protocol::SqlRequestType::DROP_TABLE_INDEX:
            _tables = _getTables(params, _batchMode);
            _indexName = params.requiredString("index_name");
            _ifExists = params.optionalBool("if_exists", _ifExists);
            break;
        case protocol::SqlRequestType::ALTER_TABLE:
            _tables = _getTables(params, _batchMode);
            _alterTableSpec = params.requiredString("alter_spec");
            break;
        case protocol::SqlRequestType::GRANT_ACCESS:
            _user = params.requiredString("user");
            _hosts = params.requiredStringVec("hosts");
            break;
        case protocol::SqlRequestType::REVOKE_ACCESS:
            _user = params.requiredString("user");
            _hosts = params.requiredStringVec("hosts");
            break;
        case protocol::SqlRequestType::TABLE_ROW_STATS:
            _tables = _getTables(params, _batchMode);
            break;
        case protocol::SqlRequestType::PERSIST_SUBCHUNKS:
            _tables = _getTables(params, _batchMode);
            _partitionByColumn = SUB_CHUNK_COLUMN;
            break;
        default:
            break;
    }
}

json WorkerSqlHttpRequest::getResult() const { return _resultSets; }

bool WorkerSqlHttpRequest::execute() {
    LOGS(_log, LOG_LVL_DEBUG, CONTEXT);

    replica::Lock lock(mtx, CONTEXT);
    checkIfCancelling(lock, __func__);

    try {
        // Pre-create the default result-set message before any operations with
        // the database service. This is needed to report errors in method _reportFailure.
        json& resultSet = _currentResultSet(lock, true);

        // Open the connection once and then manage transactions via
        // the connection handler to ensure no lingering transactions
        // are left after the completion of the request's execution (whether it's
        // successful or not).
        ConnectionHandler const h(_connector());

        // Check if this is the "batch" request which involves executing
        // a series of queries. This kind of requests needs to be processed
        // slightly differently since we need to intercept and properly handle
        // a few known (and somewhat expected) MySQL errors w/o aborting
        // the whole request.
        if (_batchMode) {
            // Count the number of failures for proper error reporting on
            // the current request.
            size_t numFailures = 0;
            bool first = true;
            for (string const& table : _tables) {
                // If this is the very first iteration of the loop then use
                // the default result set created earlier. Otherwise create
                // a new one.
                bool const create = exchange(first, false) == false;
                json& resultSet = _currentResultSet(lock, create);
                resultSet["scope"] = table;
                try {
                    h.conn->executeInOwnTransaction([&](decltype(h.conn) const& conn_) {
                        auto const query = _generateQuery(conn_, table);
                        if (query.query.empty()) {
                            // The empty query means there is nothing to execute.
                            _initResultSetAsSuccess(lock, conn_);
                            return;
                        }
                        if (query.mutexName.empty()) {
                            conn_->execute(query.query);
                        } else {
                            replica::Lock const lock(serviceProvider()->getNamedMutex(query.mutexName),
                                                     CONTEXT);
                            conn_->execute(query.query);
                        }
                        _extractResultSet(lock, conn_);
                    });
                } catch (database::mysql::ER_NO_SUCH_TABLE_ const& ex) {
                    ++numFailures;
                    resultSet["result_set"]["status_ext"] = protocol::StatusExt::NO_SUCH_TABLE;
                    resultSet["result_set"]["status_ext_str"] =
                            protocol::toString(protocol::StatusExt::NO_SUCH_TABLE);
                    resultSet["result_set"]["error"] = string(ex.what());
                } catch (database::mysql::ER_PARTITION_MGMT_ON_NONPARTITIONED_ const& ex) {
                    ++numFailures;
                    resultSet["result_set"]["status_ext"] = protocol::StatusExt::NOT_PARTITIONED_TABLE;
                    resultSet["result_set"]["status_ext_str"] =
                            protocol::toString(protocol::StatusExt::NOT_PARTITIONED_TABLE);
                    resultSet["result_set"]["error"] = string(ex.what());
                } catch (database::mysql::ER_DUP_KEYNAME_ const& ex) {
                    ++numFailures;
                    resultSet["result_set"]["status_ext"] = protocol::StatusExt::DUPLICATE_KEY;
                    resultSet["result_set"]["status_ext_str"] =
                            protocol::toString(protocol::StatusExt::DUPLICATE_KEY);
                    resultSet["result_set"]["error"] = string(ex.what());
                } catch (database::mysql::ER_CANT_DROP_FIELD_OR_KEY_ const& ex) {
                    ++numFailures;
                    resultSet["result_set"]["status_ext"] = protocol::StatusExt::CANT_DROP_KEY;
                    resultSet["result_set"]["status_ext_str"] =
                            protocol::toString(protocol::StatusExt::CANT_DROP_KEY);
                    resultSet["result_set"]["error"] = string(ex.what());
                }
            }
            if (numFailures > 0) {
                setStatus(lock, protocol::Status::FAILED, protocol::StatusExt::MULTIPLE);
            } else {
                setStatus(lock, protocol::Status::SUCCESS);
            }
        } else {
            // The scope of the result set is determined by the first table in the list (if any).
            // The attribute makes no sence for non-table requests.
            resultSet["scope"] = _tables.empty() ? "" : _tables.front();

            // TODO: the algorithm will only report a result set of the last query
            // from the multi-query collections. The implementations of the corresponding
            // requests should take this into account.
            h.conn->executeInOwnTransaction([&](decltype(h.conn) const& conn_) {
                for (auto const& query : _queries(conn_)) {
                    if (query.query.empty()) {
                        // The empty query means there is nothing to execute.
                        _initResultSetAsSuccess(lock, conn_);
                        return;
                    }
                    try {
                        if (query.mutexName.empty()) {
                            conn_->execute(query.query);
                        } else {
                            replica::Lock const lock(serviceProvider()->getNamedMutex(query.mutexName),
                                                     CONTEXT);
                            conn_->execute(query.query);
                        }
                        _extractResultSet(lock, conn_);
                    } catch (database::mysql::ER_NONEXISTING_GRANT_ const& ex) {
                        // Ignore errors reported by non-existing grants when executing REVOKE statements.
                        // These statements are presently considered as the best effort and may not always
                        // succeed.
                        if (_sqlRequestType != protocol::SqlRequestType::REVOKE_ACCESS) throw;
                        _initResultSetAsSuccess(lock, conn_);
                    }
                }
            });
            setStatus(lock, protocol::Status::SUCCESS);
        }
    } catch (database::mysql::ER_NO_SUCH_TABLE_ const& ex) {
        _reportFailure(lock, protocol::StatusExt::NO_SUCH_TABLE, ex.what());
    } catch (database::mysql::ER_PARTITION_MGMT_ON_NONPARTITIONED_ const& ex) {
        _reportFailure(lock, protocol::StatusExt::NOT_PARTITIONED_TABLE, ex.what());
    } catch (database::mysql::ER_DUP_KEYNAME_ const& ex) {
        _reportFailure(lock, protocol::StatusExt::DUPLICATE_KEY, ex.what());
    } catch (database::mysql::ER_CANT_DROP_FIELD_OR_KEY_ const& ex) {
        _reportFailure(lock, protocol::StatusExt::CANT_DROP_KEY, ex.what());
    } catch (database::mysql::Error const& ex) {
        _reportFailure(lock, protocol::StatusExt::MYSQL_ERROR, ex.what());
    } catch (invalid_argument const& ex) {
        _reportFailure(lock, protocol::StatusExt::INVALID_PARAM, ex.what());
    } catch (out_of_range const& ex) {
        _reportFailure(lock, protocol::StatusExt::LARGE_RESULT, ex.what());
    } catch (exception const& ex) {
        _reportFailure(lock, protocol::StatusExt::OTHER_EXCEPTION, ex.what());
    }
    return true;
}

shared_ptr<Connection> WorkerSqlHttpRequest::_connector() const {
    // A choice of credential for connecting to the database service depends
    // on a type of the request. For the sake of greater security, arbitrary
    // queries require a client to explicitly provide the credentials.
    // Otherwise, using credentials from the worker's configuration.
    auto connectionParams = serviceProvider()->config()->qservWorkerDbParams();
    if (_sqlRequestType == protocol::SqlRequestType::QUERY) {
        connectionParams.user = _user;
        connectionParams.password = _password;
    }
    return Connection::open(connectionParams);
}

vector<Query> WorkerSqlHttpRequest::_queries(shared_ptr<Connection> const& conn) const {
    QueryGenerator const g(conn);
    vector<Query> queries;
    switch (_sqlRequestType) {
        case protocol::SqlRequestType::QUERY:
            queries.emplace_back(Query(_query));
            break;
        case protocol::SqlRequestType::CREATE_DATABASE: {
            string const query = g.createDb(_databaseName, _ifNotExists);
            queries.emplace_back(Query(query));
            break;
        }
        case protocol::SqlRequestType::DROP_DATABASE: {
            string const query = g.dropDb(_databaseName, _ifExists);
            queries.emplace_back(Query(query));
            break;
        }
        case protocol::SqlRequestType::ENABLE_DATABASE: {
            // Using REPLACE instead of INSERT to avoid hitting the DUPLICATE KEY error
            // if such entry already exists in the table.
            string const query = g.replace("qservw_worker", "Dbs", _databaseName);
            queries.emplace_back(Query(query));
            break;
        }
        case protocol::SqlRequestType::DISABLE_DATABASE: {
            string const where = g.where(g.eq("db", _databaseName));
            queries.emplace_back(Query(g.delete_(g.id("qservw_worker", "Chunks")) + where));
            queries.emplace_back(Query(g.delete_(g.id("qservw_worker", "Dbs")) + where));
            break;
        }
        case protocol::SqlRequestType::GRANT_ACCESS: {
            for (auto const& host : _hosts) {
                string const query = g.grant("ALL", _databaseName, _user, host);
                queries.emplace_back(Query(query));
            }
            break;
        }
        case protocol::SqlRequestType::REVOKE_ACCESS: {
            for (auto const& host : _hosts) {
                string const query = g.revoke("ALL", _databaseName, _user, host);
                queries.emplace_back(Query(query));
            }
            break;
        }
        default:
            // The remaining remaining types of requests require the name of a table
            // affected by the operation.
            queries.emplace_back(_generateQuery(conn, _tables[0]));
            break;
    }
    return queries;
}

Query WorkerSqlHttpRequest::_generateQuery(shared_ptr<Connection> const& conn, string const& table) const {
    QueryGenerator const g(conn);
    SqlId const databaseTable = g.id(_databaseName, table);
    switch (_sqlRequestType) {
        case protocol::SqlRequestType::CREATE_TABLE: {
            list<string> const keys;
            string query = g.createTable(databaseTable, _ifNotExists, _columns, keys, _engine, _comment,
                                         _charsetName, _collationName);

            // If MySQL partitioning was requested for the table then configure partitioning
            // parameters and add the initial partition corresponding to the default
            // transaction identifier. The table will be partitioned based on values of
            // the transaction identifiers in the specified column.
            string const partitionByColumn = _partitionByColumn;
            if (!partitionByColumn.empty()) {
                TransactionId const defaultTransactionId = 0;
                query += g.partitionByList(partitionByColumn) + g.partition(defaultTransactionId);
            }
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::DROP_TABLE: {
            string const query = g.dropTable(databaseTable, _ifExists);
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::DROP_TABLE_PARTITION: {
            string const query = g.alterTable(databaseTable) + g.dropPartition(_transactionId, _ifExists);
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::REMOVE_TABLE_PARTITIONING: {
            string const query = g.alterTable(databaseTable) + g.removePartitioning();
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::CREATE_TABLE_INDEX: {
            string spec;
            if (_index.spec.type() != SqlIndexSpec::Type::DEFAULT) {
                spec = _index.spec.str();
            }
            string const query = g.createIndex(databaseTable, _index.name, spec, _index.keys, _ifNotExists,
                                               _index.comment);
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::DROP_TABLE_INDEX: {
            string const query = g.dropIndex(databaseTable, _indexName, _ifExists);
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::GET_TABLE_INDEX: {
            return Query(g.showIndexes(databaseTable));
        }
        case protocol::SqlRequestType::ALTER_TABLE: {
            string const query = g.alterTable(databaseTable, _alterTableSpec);
            return Query(query, databaseTable.str);
        }
        case protocol::SqlRequestType::TABLE_ROW_STATS: {
            // The transaction identifier column is not required to be present in
            // the legacy catalogs (ingested w/o super-transactions), or in (the narrow) tables
            // in which the column was removed to save disk space. The query generator
            // implemented below accounts for this scenario by consulting MySQL's
            // information schema. If the column isn't present then the default transaction
            // identifier 0 will be injected into the result set.
            string query = g.select(Sql::COUNT_STAR) +
                           g.from(DoNotProcess(g.id("information_schema", "COLUMNS"))) +
                           g.where(g.eq("TABLE_SCHEMA", _databaseName), g.eq("TABLE_NAME", table),
                                   g.eq("COLUMN_NAME", "qserv_trans_id"));
            int count = 0;
            selectSingleValue(conn, query, count);
            if (count == 0) {
                string const query =
                        g.select(g.as(g.val(0), "qserv_trans_id"), g.as(Sql::COUNT_STAR, "num_rows")) +
                        g.from(DoNotProcess(databaseTable));
                return Query(query);
            }
            query = g.select("qserv_trans_id", g.as(Sql::COUNT_STAR, "num_rows")) +
                    g.from(DoNotProcess(databaseTable)) + g.groupBy("qserv_trans_id");
            return Query(query);
        }
        case protocol::SqlRequestType::PERSIST_SUBCHUNKS: {
            auto const subChunks = _getSubChunks(table);
            string const prefix = "cs";
            if (isPartitionedLike(conn, _databaseName, table, "LIST", prefix)) {
                return Query();
            } else {
                string const query = g.alterTable(databaseTable, g.partitionByList(_partitionByColumn) +
                                                                         g.partitions(subChunks, prefix));
                return Query(query, databaseTable.str);
            }
        }
        default:
            throw invalid_argument(
                    CONTEXT + " not the table-scope request type: " + protocol::toString(_sqlRequestType));
    }
}

vector<int32_t> WorkerSqlHttpRequest::_getSubChunks(string const& tableName) const {
    if (_databaseName.empty()) {
        throw std::logic_error(CONTEXT + " the name of the database is not provided for the request");
    }

    // This will throw std::invalid_argument if the table name does not follow the expected convention.
    ChunkedTable const table(tableName);

    // These calls will throw if the database or family information is not found in the configuration.
    auto const database = serviceProvider()->config()->databaseInfo(_databaseName);
    auto const family = serviceProvider()->config()->databaseFamilyInfo(database.family);

    lsst::sphgeom::Chunker chunker(family.numStripes, family.numSubStripes);
    return chunker.getAllSubChunks(table.chunk());
}

void WorkerSqlHttpRequest::_initResultSetAsSuccess(replica::Lock const& lock,
                                                   shared_ptr<Connection> const& conn) {
    LOGS(_log, LOG_LVL_DEBUG, CONTEXT);

    json& resultSet = _currentResultSet(lock);
    resultSet["result_set"]["status_ext"] = protocol::StatusExt::NONE;
    resultSet["result_set"]["status_ext_str"] = protocol::toString(protocol::StatusExt::NONE);
    resultSet["result_set"]["error"] = "";

    // Now carry over the actual rest set (if any)
    resultSet["result_set"]["char_set_name"] = conn->charSetName();
    resultSet["result_set"]["has_result"] = 0;
}

void WorkerSqlHttpRequest::_extractResultSet(replica::Lock const& lock, shared_ptr<Connection> const& conn) {
    LOGS(_log, LOG_LVL_DEBUG, CONTEXT);

    json& resultSet = _currentResultSet(lock);
    resultSet["result_set"]["status_ext"] = protocol::StatusExt::NONE;
    resultSet["result_set"]["status_ext_str"] = protocol::toString(protocol::StatusExt::NONE);
    resultSet["result_set"]["error"] = "";

    // Now carry over the actual rest set (if any)
    resultSet["result_set"]["char_set_name"] = conn->charSetName();
    resultSet["result_set"]["has_result"] = conn->hasResult() ? 1 : 0;
    if (conn->hasResult()) {
        resultSet["result_set"]["fields"] = conn->fieldsToJson();
        resultSet["result_set"]["rows"] = json::array();
        json& rowsJson = resultSet["result_set"]["rows"];
        size_t numRowsProcessed = 0;
        Row row;
        while (conn->next(row)) {
            if (_maxRows != 0) {
                if (numRowsProcessed >= _maxRows) {
                    throw out_of_range(CONTEXT + " max_rows=" + to_string(_maxRows) + " limit exceeded");
                }
                ++numRowsProcessed;
            }
            rowsJson.push_back(row.toJson(_binaryEncodingMode));
        }
    }
}

void WorkerSqlHttpRequest::_reportFailure(replica::Lock const& lock, protocol::StatusExt statusExt,
                                          string const& error) {
    LOGS(_log, LOG_LVL_ERROR, CONTEXT << " exception: " << error);

    // Note that the actual reason for a query to fail is recorded in its
    // result set, while the final state of the whole request may vary
    // depending on a kind of the request - if it's a simple or the "batch"
    // request.
    json& resultSet = _currentResultSet(lock);
    resultSet["result_set"]["status_ext"] = statusExt;
    resultSet["result_set"]["status_ext_str"] = protocol::toString(statusExt);
    resultSet["result_set"]["error"] = error;
    if (_batchMode) {
        setStatus(lock, protocol::Status::FAILED, protocol::StatusExt::MULTIPLE);
    } else {
        // For non-batch requests the failure of a single query is considered as a failure
        // of the whole request. Hence we're reporting the error message as well.
        setStatus(lock, protocol::Status::FAILED, statusExt, error);
    }
}

json& WorkerSqlHttpRequest::_currentResultSet(replica::Lock const& lock, bool create) {
    if (create) {
        json resultSet = json::object({{"scope", string()}, {"result_set", json::object()}});
        _resultSets.push_back(resultSet);
    }
    if (_resultSets.size() != 0) return _resultSets.back();
    throw logic_error(CONTEXT + " the operation is not allowed in this state");
}

}  // namespace lsst::qserv::replica
