// -*- LSST-C++ -*-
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

// System headers
#include <string>
#include <tuple>
#include <unistd.h>
#include <vector>

// Third-party headers
#include "boost/asio.hpp"
#include "nlohmann/json.hpp"

// Boost unit test header
#define BOOST_TEST_MODULE Czar_1
#include <boost/test/unit_test.hpp>

// LSST headers
#include "lsst/log/Log.h"

// Qserv headers
#include "czar/ActiveWorker.h"
#include "czar/CzarDatabaseChunks.h"
#include "czar/CzarFamilyMap.h"
#include "css/CssAccess.h"
#include "qmeta/QMeta.h"
#include "qproc/SecondaryIndex.h"

namespace test = boost::test_tools;
using namespace lsst::qserv;

namespace lsst::qserv::czar {

class CzarDatabaseChunksTestAccess {
public:
    static void setFamilyMaps(CzarFamilyMap::Ptr const& familyMap,
                              std::shared_ptr<CzarFamilyMap::FamilyMapType> const& maps) {
        familyMap->_familyMap = maps;
    }

    static void setWorkerState(ActiveWorker& worker, ActiveWorker::State state) { worker._state = state; }
};

}  // namespace lsst::qserv::czar

namespace {
LOG_LOGGER _log = LOG_GET("lsst.qserv.czar.testCzar");
}

using namespace std;

BOOST_AUTO_TEST_SUITE(Suite)

void insertIntoQChunkMap(qmeta::QMetaChunkMap& qChunkMap, string const& workerId, string const& dbName,
                         string const& tableName, unsigned int chunkNum, size_t sz) {
    qChunkMap.workers[workerId][dbName][tableName].push_back(qmeta::QMetaChunkMap::ChunkInfo{chunkNum, sz});
}

qmeta::QMetaChunkMap convertJsonToChunkMap(nlohmann::json const& jsChunks) {
    qmeta::QMetaChunkMap qChunkMap;
    for (auto const& [workerId, dbs] : jsChunks.items()) {
        for (auto const& [dbName, tables] : dbs.items()) {
            for (auto const& [tableName, chunks] : tables.items()) {
                for (auto const& [index, chunkNumNSz] : chunks.items()) {
                    try {
                        int64_t chunkNum = chunkNumNSz.at(0);
                        int64_t sz = chunkNumNSz.at(1);
                        LOGS(_log, LOG_LVL_DEBUG,
                             "workerdId=" << workerId << " db=" << dbName << " table=" << tableName
                                          << " chunk=" << chunkNum << " sz=" << sz);
                        insertIntoQChunkMap(qChunkMap, workerId, dbName, tableName, chunkNum, sz);
                    } catch (invalid_argument const& exc) {
                        throw czar::ChunkMapException(
                                ERR_LOC, string(__func__) + " invalid_argument workerdId=" + workerId +
                                                 " db=" + dbName + " table=" + tableName +
                                                 " chunk=" + to_string(chunkNumNSz) + " " + exc.what());
                    } catch (out_of_range const& exc) {
                        throw czar::ChunkMapException(
                                ERR_LOC, string(__func__) + " out_of_range workerdId=" + workerId +
                                                 " db=" + dbName + " table=" + tableName +
                                                 " chunk=" + to_string(chunkNumNSz) + " " + exc.what());
                    }
                }
            }
        }
    }
    return qChunkMap;
}

BOOST_AUTO_TEST_CASE(CzarChunkMap) {
    // Each chunk only occurs on one worker
    string test1 = R"(
    {
      "ce1c1b79-e6fb-11ee-a46b-0242c0a80308":
           {"qcase01":
              {"Object":[[1234567890,0],[6630,1460],[6800,6068],[6968,1000],[6971,2716],[7140,4556],[7310,2144],[7648,1568]],  
               "Source":[[1234567890,0],[6630,37084],[6800,163888],[6968,33044],[6971,67016],[7140,145300],[7310,83872],[7648,30096]]
              },
            "qcase02":
              {"Object":[[1234567890,0],[7310,0]],
               "Source":[[1234567890,0],[7310,0]]
              },
            "qcase03":
              {"RefDeepSrcMatch":[[1234567890,0],[7165,76356]],
               "RefObject":[[1234567890,0],[7165,119616]],
               "RunDeepForcedSource":[[1234567890,0],[7165,130617531]],
               "RunDeepSource":[[1234567890,0],[7165,578396]]
              }
           },
      "ddc3f1b9-e6fb-11ee-a46b-0242c0a80304":
           {"qcase01":
              {"Object":[[1234567890,0],[6631,1612],[6801,4752],[6970,5780],[7138,3212],[7308,2144],[7478,4608]],
               "Source":[[1234567890,0],[6631,45724],[6801,123940],[6970,151660],[7138,97252],[7308,56784],[7478,99304]]
              },
            "qcase02":
              {"Object":[[1234567890,0],[7480,1055000]],
               "Source":[[1234567890,0],[7480,2259419]]
              },
            "qcase03":
              {"RefDeepSrcMatch":[[1234567890,0],[6995,7728]],
               "RefObject":[[1234567890,0],[6995,10920]],
               "RunDeepForcedSource":[[1234567890,0],[6995,11708834]],
               "RunDeepSource":[[1234567890,0],[6995,58604]]
              }
           }
    }
    )";

    /// 3 workers, each containing all chunks.
    string test2 = R"(
    {
      "ce1c1b79-e6fb-11ee-a46b-0242c0a80308":
           {"qcase01":
              {"Object":[[1234567890,0],[6631,1612],[6801,4752],[6970,5780],[7138,3212],[7308,2144],[7478,4608],
                         [6630,1460],[6800,6068],[6968,1000],[6971,2716],[7140,4556],[7310,2144],[7648,1568]],
               "Source":[[1234567890,0],[6631,45724],[6801,123940],[6970,151660],[7138,97252],[7308,56784],[7478,99304],
                         [6630,37084],[6800,163888],[6968,33044],[6971,67016],[7140,145300],[7310,83872],[7648,30096]]
              },
            "qcase02":
              {"Object":[[1234567890,0],[7480,1055000],[7310,0]],
               "Source":[[1234567890,0],[7480,2259419],[7310,0]]
              },
            "qcase03":
              {"RefDeepSrcMatch":[[1234567890,0],[6995,7728],[7165,76356]],
               "RefObject":[[1234567890,0],[6995,10920],[7165,119616]],
               "RunDeepForcedSource":[[1234567890,0],[6995,11708834],[7165,130617531]],
               "RunDeepSource":[[1234567890,0],[6995,58604],[7165,578396]]
              }
           },
      "brnd1b79-e6fb-11ee-a46b-0242c0a80308":
           {"qcase01":
              {"Object":[[1234567890,0],[6631,1612],[6801,4752],[6970,5780],[7138,3212],[7308,2144],[7478,4608],
                         [6630,1460],[6800,6068],[6968,1000],[6971,2716],[7140,4556],[7310,2144],[7648,1568]],
               "Source":[[1234567890,0],[6631,45724],[6801,123940],[6970,151660],[7138,97252],[7308,56784],[7478,99304],
                         [6630,37084],[6800,163888],[6968,33044],[6971,67016],[7140,145300],[7310,83872],[7648,30096]]
              },
            "qcase02":
              {"Object":[[1234567890,0],[7480,1055000],[7310,0]],
               "Source":[[1234567890,0],[7480,2259419],[7310,0]]
              },
            "qcase03":
              {"RefDeepSrcMatch":[[1234567890,0],[6995,7728],[7165,76356]],
               "RefObject":[[1234567890,0],[6995,10920],[7165,119616]],
               "RunDeepForcedSource":[[1234567890,0],[6995,11708834],[7165,130617531]],
               "RunDeepSource":[[1234567890,0],[6995,58604],[7165,578396]]
              }
           },
      "ddc3f1b9-e6fb-11ee-a46b-0242c0a80304":
           {"qcase01":
              {"Object":[[1234567890,0],[6631,1612],[6801,4752],[6970,5780],[7138,3212],[7308,2144],[7478,4608],
                         [6630,1460],[6800,6068],[6968,1000],[6971,2716],[7140,4556],[7310,2144],[7648,1568]],
               "Source":[[1234567890,0],[6631,45724],[6801,123940],[6970,151660],[7138,97252],[7308,56784],[7478,99304],
                         [6630,37084],[6800,163888],[6968,33044],[6971,67016],[7140,145300],[7310,83872],[7648,30096]]
              },
            "qcase02":
              {"Object":[[1234567890,0],[7480,1055000],[7310,0]],
               "Source":[[1234567890,0],[7480,2259419],[7310,0]]
              },
            "qcase03":
              {"RefDeepSrcMatch":[[1234567890,0],[6995,7728],[7165,76356]],
               "RefObject":[[1234567890,0],[6995,10920],[7165,119616]],
               "RunDeepForcedSource":[[1234567890,0],[6995,11708834],[7165,130617531]],
               "RunDeepSource":[[1234567890,0],[6995,58604],[7165,578396]]
              }
           }
    }
    )";

    auto dbToFamily = make_shared<czar::CzarFamilyMap::DbNameToFamilyNameType>();
    czar::CzarFamilyMap czFamMap(dbToFamily);

    auto jsTest1 = nlohmann::json::parse(test1);
    qmeta::QMetaChunkMap qChunkMap1 = convertJsonToChunkMap(jsTest1);
    auto familyMap = czFamMap.makeNewMaps(qChunkMap1, true);
    czar::CzarFamilyMap::verify(familyMap);  // Throws on failure.
    LOGS(_log, LOG_LVL_DEBUG, "CzarFamilyMap test 1 passed");

    auto jsTest2 = nlohmann::json::parse(test2);
    qmeta::QMetaChunkMap qChunkMap2 = convertJsonToChunkMap(jsTest2);
    auto familyMap2 = czFamMap.makeNewMaps(qChunkMap2, true);
    czar::CzarFamilyMap::verify(familyMap2);  // Throws on failure.
    LOGS(_log, LOG_LVL_DEBUG, "CzarFamilyMap test 2 passed");
}

BOOST_AUTO_TEST_CASE(CzarDatabaseChunks) {
    nlohmann::json cssData = {{"/css_meta/version", "1"},
                              {"/DBS", ""},
                              {"/DBS/dbA", "READY"},
                              {"/DBS/dbA/partitioningId", "0000000001"},
                              {"/DBS/dbA/TABLES", ""},
                              {"/DBS/dbB", "DO_NOT_USE"},
                              {"/PARTITIONING", ""},
                              {"/PARTITIONING/_0000000001", ""},
                              {"/PARTITIONING/_0000000001/nStripes", "1"},
                              {"/PARTITIONING/_0000000001/nSubStripes", "1"},
                              {"/PARTITIONING/_0000000001/overlap", "0.0"}};
    auto addTableWithChunks = [&cssData](std::string const& tableName, std::vector<int> const& chunkIds,
                                         std::string const& status) {
        std::string const tablePath = "/DBS/dbA/TABLES/" + tableName;
        cssData[tablePath] = status;
        cssData[tablePath + "/CHUNKS"] = "";
        for (auto const chunkId : chunkIds) {
            std::string const chunkPath = tablePath + "/CHUNKS/" + std::to_string(chunkId);
            cssData[chunkPath] = "";
            cssData[chunkPath + "/REPLICAS"] = "";
            cssData[chunkPath + "/REPLICAS/replica1"] = "";
        }
    };
    addTableWithChunks("tableA", {4, 11}, "READY");
    addTableWithChunks("tableB", {11, 16}, "READY");
    addTableWithChunks("pendingTable", {99}, "PENDING_CREATE:123");
    auto css = css::CssAccess::createFromData(cssData.dump());

    auto secondaryIndex = std::make_shared<qproc::SecondaryIndex>();
    auto const beforeConstruction = millisecSinceEpoch(CLOCK::now());
    czar::CzarDatabaseChunks databaseChunks(css, secondaryIndex);
    auto const afterConstruction = millisecSinceEpoch(CLOCK::now());
    auto const result = databaseChunks.getDatabaseChunks();

    BOOST_REQUIRE_EQUAL(result->size(), 2U);
    BOOST_REQUIRE_EQUAL(result->at("dbA").size(), 1U);
    BOOST_CHECK_EQUAL(result->at("dbA")[0], 0);
    BOOST_CHECK(result->at("dbB").empty());

    auto const snapshot = databaseChunks.databaseChunkMapToJson();
    nlohmann::json const expectedMap = {{"dbA", {0}}, {"dbB", nlohmann::json::array()}};
    BOOST_REQUIRE_EQUAL(snapshot.size(), 2U);
    BOOST_CHECK(snapshot.at("databaseChunkMap") == expectedMap);
    auto const updateTime = snapshot.at("lastChunkMapUpdate").get<uint64_t>();
    BOOST_CHECK_GE(updateTime, beforeConstruction);
    BOOST_CHECK_LE(updateTime, afterConstruction);

    auto const initialMissing = databaseChunks.missingToJson();
    BOOST_REQUIRE_EQUAL(initialMissing.size(), 3U);
    BOOST_CHECK(initialMissing.at("missingFamilyChunks") == nlohmann::json::array());
    BOOST_CHECK(initialMissing.at("unavailableChunks") == nlohmann::json::array());
    BOOST_CHECK_EQUAL(initialMissing.at("lastAvailabilityUpdate").get<uint64_t>(), 0U);

    (*result)["dbMissing"] = {4};
    auto const modifiedSnapshot = databaseChunks.databaseChunkMapToJson();
    BOOST_CHECK(modifiedSnapshot.at("databaseChunkMap").at("dbMissing") == nlohmann::json::array({4}));
    BOOST_CHECK(snapshot.at("databaseChunkMap") == expectedMap);
    auto const familyMap = std::make_shared<czar::CzarFamilyMap>(
            std::make_shared<czar::CzarFamilyMap::DbNameToFamilyNameType>());
    auto const activeWorkers = std::make_shared<czar::ActiveWorkerMap>();
    auto const beforeAvailabilityCheck = millisecSinceEpoch(CLOCK::now());
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    auto const afterAvailabilityCheck = millisecSinceEpoch(CLOCK::now());
    czar::CzarDatabaseChunks::DatabaseChunkSet const allChunks = {{"dbA", 0}, {"dbMissing", 4}};
    BOOST_CHECK(*databaseChunks.getMissingFamilyChunks() == allChunks);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == allChunks);
    auto const missingSnapshot = databaseChunks.missingToJson();
    auto const allChunksJson = nlohmann::json::array(
            {nlohmann::json::array({"dbA", 0}), nlohmann::json::array({"dbMissing", 4})});
    BOOST_CHECK(missingSnapshot.at("missingFamilyChunks") == allChunksJson);
    BOOST_CHECK(missingSnapshot.at("unavailableChunks") == allChunksJson);
    auto const availabilityTime = missingSnapshot.at("lastAvailabilityUpdate").get<uint64_t>();
    BOOST_CHECK_GE(availabilityTime, beforeAvailabilityCheck);
    BOOST_CHECK_LE(availabilityTime, afterAvailabilityCheck);

    qmeta::QMetaChunkMap qChunkMap;
    insertIntoQChunkMap(qChunkMap, "worker1", "dbA", "tableA", 0, 1);
    insertIntoQChunkMap(qChunkMap, "worker2", "dbA", "tableA", 0, 1);
    auto maps = familyMap->makeNewMaps(qChunkMap, false);
    czar::CzarDatabaseChunksTestAccess::setFamilyMaps(familyMap, maps);
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    czar::CzarDatabaseChunks::DatabaseChunkSet const missingChunks = {{"dbMissing", 4}};
    BOOST_CHECK(*databaseChunks.getMissingFamilyChunks() == missingChunks);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == allChunks);
    auto const partialMissing = databaseChunks.missingToJson();
    BOOST_CHECK(partialMissing.at("missingFamilyChunks") ==
                nlohmann::json::array({nlohmann::json::array({"dbMissing", 4})}));
    BOOST_CHECK(partialMissing.at("unavailableChunks") == allChunksJson);
    BOOST_CHECK(missingSnapshot.at("missingFamilyChunks") == allChunksJson);

    auto czInfo = protojson::CzarContactInfo::create("czar", 1, 2022, "localhost", 0);
    protojson::AuthContext authContext("instance", "auth");
    protojson::WorkerContactInfo::WCMap workerContacts = {
            {"worker1",
             protojson::WorkerContactInfo::create("worker1", "host1", "host1", 25010, CLOCK::now())},
            {"worker2",
             protojson::WorkerContactInfo::create("worker2", "host2", "host2", 25010, CLOCK::now())}};
    activeWorkers->updateMap(workerContacts, czInfo, authContext);
    auto worker1 = activeWorkers->getActiveWorker("worker1");
    auto worker2 = activeWorkers->getActiveWorker("worker2");

    databaseChunks.checkAvailability(familyMap, activeWorkers);
    BOOST_CHECK(*databaseChunks.getMissingFamilyChunks() == missingChunks);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == allChunks);

    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker1, czar::ActiveWorker::DEAD);
    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker2, czar::ActiveWorker::ALIVE);
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    BOOST_CHECK(*databaseChunks.getMissingFamilyChunks() == missingChunks);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == missingChunks);

    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker1, czar::ActiveWorker::ALIVE);
    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker2, czar::ActiveWorker::DEAD);
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == missingChunks);

    insertIntoQChunkMap(qChunkMap, "worker1", "dbMissing", "tableA", 4, 1);
    czar::CzarDatabaseChunksTestAccess::setFamilyMaps(familyMap, familyMap->makeNewMaps(qChunkMap, false));
    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker2, czar::ActiveWorker::ALIVE);
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    BOOST_CHECK(databaseChunks.getMissingFamilyChunks()->empty());
    BOOST_CHECK(databaseChunks.getUnavailableChunks()->empty());
    auto const noMissing = databaseChunks.missingToJson();
    BOOST_CHECK(noMissing.at("missingFamilyChunks") == nlohmann::json::array());
    BOOST_CHECK(noMissing.at("unavailableChunks") == nlohmann::json::array());

    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker1, czar::ActiveWorker::QUESTIONABLE);
    czar::CzarDatabaseChunksTestAccess::setWorkerState(*worker2, czar::ActiveWorker::DEAD);
    databaseChunks.checkAvailability(familyMap, activeWorkers);
    BOOST_CHECK(*databaseChunks.getUnavailableChunks() == allChunks);

    auto const beforeUpdate = millisecSinceEpoch(CLOCK::now());
    databaseChunks.update();
    auto const afterUpdate = millisecSinceEpoch(CLOCK::now());
    BOOST_CHECK(databaseChunks.getDatabaseChunks()->count("dbMissing") == 0U);
    auto const updatedSnapshot = databaseChunks.databaseChunkMapToJson();
    BOOST_CHECK(updatedSnapshot.at("databaseChunkMap") == expectedMap);
    auto const updatedTime = updatedSnapshot.at("lastChunkMapUpdate").get<uint64_t>();
    BOOST_CHECK_GE(updatedTime, beforeUpdate);
    BOOST_CHECK_LE(updatedTime, afterUpdate);
}

BOOST_AUTO_TEST_SUITE_END()
