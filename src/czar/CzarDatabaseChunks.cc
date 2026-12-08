/*
 * This file is part of qserv.
 *
 * Developed for the LSST Data Management System.
 * This product includes software developed by the LSST Project
 * (https://www.lsst.org).
 * See the COPYRIGHT file at the top-level directory of this distribution
 * for details of code ownership.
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
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

// Class header
#include "czar/CzarDatabaseChunks.h"

// System headers
#include <cassert>
#include <set>

// LSST headers
#include "lsst/log/Log.h"

// Qserv headers
#include "css/CssAccess.h"
#include "css/CssError.h"
#include "css/EmptyChunks.h"
#include "czar/ActiveWorker.h"
#include "czar/CzarFamilyMap.h"
#include "qproc/ChunkSpec.h"
#include "qproc/IndexMap.h"
#include "qproc/SecondaryIndex.h"

using namespace std;

namespace {

LOG_LOGGER _log = LOG_GET("lsst.qserv.czar.CzarDatabaseChunks");

}

namespace lsst::qserv::czar {

CzarDatabaseChunks::CzarDatabaseChunks(shared_ptr<css::CssAccess> const& css,
                                       shared_ptr<qproc::SecondaryIndex> const& secondaryIndex)
        : _css(css), _secondaryIndex(secondaryIndex) {
    assert(_css != nullptr);
    assert(_secondaryIndex != nullptr);
    update();
}

nlohmann::json CzarDatabaseChunks::databaseChunkMapToJson() const {
    VLOCK(lck, _mtx);
    return {{"databaseChunkMap", *_databaseChunkMap},
            {"lastChunkMapUpdate", millisecSinceEpoch(_lastChunkMapUpdate)}};
}

nlohmann::json CzarDatabaseChunks::missingToJson() const {
    VLOCK(lck, _mtx);
    return {{"missingFamilyChunks", *_missingFamilyChunks},
            {"unavailableChunks", *_unavailableChunks},
            {"lastAvailabilityUpdate", millisecSinceEpoch(_lastAvailabilityUpdate)}};
}

qproc::ChunkSpecVector CzarDatabaseChunks::_setupChunking(string const& dbName) const {
    css::StripingParams partStriping = _css->getDbStriping(dbName);
    if (partStriping.isDefaultConstructed()) {
        return {};
    }
    auto const im = make_shared<qproc::IndexMap>(partStriping, _secondaryIndex);
    qproc::ChunkSpecVector csv;
    qproc::ChunkSpecVector csvResult;
    csv = im->getAllChunks();

    // Filter out empty chunks
    std::shared_ptr<IntSet> eSet = std::make_shared<IntSet>();
    std::shared_ptr<IntSet const> emptyChunksRes = _css->getEmptyChunks()->getEmpty(dbName);
    if (emptyChunksRes != nullptr) {
        eSet->insert(emptyChunksRes->begin(), emptyChunksRes->end());
    }

    for (auto const& chunkSpec : csv) {
        if (eSet->count(chunkSpec.chunkId) == 0) {  // chunk not in empty?
            csvResult.push_back(chunkSpec);
        }
    }
    return csvResult;
}

void CzarDatabaseChunks::checkAvailability(std::shared_ptr<CzarFamilyMap> const& familyMap,
                                           std::shared_ptr<ActiveWorkerMap> const& activeWorkerMap) {
    DatabaseChunkSetPtr missingFamilyChunks = std::make_shared<DatabaseChunkSet>();
    DatabaseChunkSetPtr unavailableChunks = std::make_shared<DatabaseChunkSet>();
    auto const dbChunkMap = _databaseChunkMap;
    for (auto const& [databaseName, chunkIds] : *dbChunkMap) {
        auto const familyChunks = familyMap->getChunkMap(databaseName);
        std::shared_ptr<CzarChunkMap::ChunkMap const> chunks;
        if (familyChunks != nullptr) {
            chunks = familyChunks->getMaps().first;
        }
        for (auto const chunkId : chunkIds) {
            CzarChunkMap::ChunkData::Ptr chunk;
            if (chunks != nullptr) {
                auto const iter = chunks->find(chunkId);
                if (iter != chunks->end()) {
                    chunk = iter->second;
                }
            }
            bool available = false;
            if (chunk == nullptr) {
                missingFamilyChunks->emplace(databaseName, chunkId);
            } else {
                for (auto const& [workerId, workerData] : chunk->getWorkerHasThisMapCopy()) {
                    if (workerData.expired()) continue;
                    auto const worker = activeWorkerMap->getActiveWorker(workerId);
                    if (worker != nullptr && worker->getState() == ActiveWorker::ALIVE) {
                        available = true;
                        break;
                    }
                }
            }
            if (!available) {
                unavailableChunks->emplace(databaseName, chunkId);
            }
        }
    }
    VLOCK(lck, _mtx);
    _missingFamilyChunks = missingFamilyChunks;
    _unavailableChunks = unavailableChunks;
    _lastAvailabilityUpdate = CLOCK::now();
}

CzarDatabaseChunks::DatabaseChunkMapPtr CzarDatabaseChunks::_buildDatabaseChunks() {
    DatabaseChunkMapPtr databaseChunks = std::make_shared<DatabaseChunkMap>();
    LOGS(_log, LOG_LVL_WARN, "&&& CzarDatabaseChunks::_buildDatabaseChunks() a");
    try {
        LOGS(_log, LOG_LVL_WARN, "&&& CzarDatabaseChunks::_buildDatabaseChunks() b");
        for (auto const& databaseName : _css->getDbNames()) {
            qproc::ChunkSpecVector chunkSpecVector = _setupChunking(databaseName);
            auto& chunkIds = (*databaseChunks)[databaseName];
            for (auto const& chunkSpec : chunkSpecVector) {
                chunkIds.push_back(chunkSpec.chunkId);
                LOGS(_log, LOG_LVL_WARN,
                     "&&& CzarDatabaseChunks::_buildDatabaseChunks() c databaseName="
                             << databaseName << " chunkId=" << chunkSpec.chunkId);
            }
        }
    } catch (css::CssError const& exc) {
        LOGS(_log, LOG_LVL_ERROR, "CzarDatabaseChunks::_buildDatabaseChunks() exception: " << exc.what());
        // This should show up at the top of the database list and this happens frequently at startup and
        // usually never again. This is the easiest way to get this problem visible and there may be
        // other useful information message.
        string msg = string("0_error_css ") + exc.what();
        vector<int> errVec = {0};
        (*databaseChunks)[msg] = errVec;
    }
    LOGS(_log, LOG_LVL_WARN,
         "&&& CzarDatabaseChunks::_buildDatabaseChunks() end sz=" << databaseChunks->size());
    return databaseChunks;
}

}  // namespace lsst::qserv::czar
