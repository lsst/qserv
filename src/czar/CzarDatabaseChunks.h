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

#ifndef LSST_QSERV_CZAR_CZARDATABASECHUNKS_H
#define LSST_QSERV_CZAR_CZARDATABASECHUNKS_H

// System headers
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

// Third-party headers
#include "nlohmann/json.hpp"

// Qserv headers
//&&&#include "css/CssAccess.h"
#include "global/clock_defs.h"
#include "qproc/ChunkSpec.h"
#include "util/Mutex.h"

namespace lsst::qserv::css {
class CssAccess;
}

namespace lsst::qserv::qproc {
class SecondaryIndex;
}

namespace lsst::qserv::czar {

class ActiveWorkerMap;
class CzarFamilyMap;

/// Read CSS and return the chunkId's associated with each database.
class CzarDatabaseChunks {
public:
    using Ptr = std::shared_ptr<CzarDatabaseChunks>;
    using DatabaseChunkMap = std::map<std::string, std::vector<int>>;
    using DatabaseChunkMapPtr = std::shared_ptr<DatabaseChunkMap>;
    using DatabaseChunkSet = std::set<std::pair<std::string, int>>;
    using DatabaseChunkSetPtr = std::shared_ptr<DatabaseChunkSet>;

    //&&&explicit CzarDatabaseChunks(std::shared_ptr<css::CssAccess> const& css);
    CzarDatabaseChunks(std::shared_ptr<css::CssAccess> const& css,
                       std::shared_ptr<qproc::SecondaryIndex> const& secondaryIndex);

    DatabaseChunkMapPtr getDatabaseChunks() const { return _databaseChunkMap; }

    /// Return the databaseChunkMap and lastChunkMapUpdate (milliseconds since the Unix epoch).
    nlohmann::json databaseChunkMapToJson() const;

    /** Replace the missing-family and unavailable-chunk sets using the current maps.
     * Only ALIVE workers count as available; missing-family chunks are also unavailable.
     */
    void checkAvailability(std::shared_ptr<CzarFamilyMap> const& familyMap,
                           std::shared_ptr<ActiveWorkerMap> const& activeWorkerMap);

    /// Return database/chunk pairs absent from the family map on the last check.
    DatabaseChunkSetPtr const& getMissingFamilyChunks() const { return _missingFamilyChunks; }
    /// Return database/chunk pairs with no ALIVE replica on the last check.
    DatabaseChunkSetPtr const& getUnavailableChunks() const { return _unavailableChunks; }

    /** Return missingFamilyChunks and unavailableChunks as arrays of [database, chunk] pairs, and
     * lastAvailabilityUpdate in milliseconds since the Unix epoch (0 before the first check).
     */
    nlohmann::json missingToJson() const;

    /// This only updates _databaseChunkMap
    void update() {
        auto dbChunkMap = _buildDatabaseChunks();
        VLOCK(lck, _mtx);
        _databaseChunkMap = dbChunkMap;
        _lastChunkMapUpdate = CLOCK::now();
    }

    void update(std::shared_ptr<CzarFamilyMap> const& familyMap,
                std::shared_ptr<ActiveWorkerMap> const& activeWorkerMap) {
        update();
        checkAvailability(familyMap, activeWorkerMap);
    }

private:
    /** Return a new DatabaseChunkMap object that contains all CSS databases mapped to sorted,
     *  unique chunkId's from their READY tables.
     */
    DatabaseChunkMapPtr _buildDatabaseChunks();

    /** Return a vector of ChunkSpec objects for the given database name.
     *  The ChunkSpec objects are sorted by chunkId. It's very similar to QuerySession::setupChunking.
     */
    qproc::ChunkSpecVector _setupChunking(std::string const& dbName) const;

    std::shared_ptr<css::CssAccess> _css;  ///< This has its own thread protection.
    std::shared_ptr<qproc::SecondaryIndex> _secondaryIndex;

    DatabaseChunkMapPtr _databaseChunkMap;
    TIMEPOINT _lastChunkMapUpdate;
    DatabaseChunkSetPtr _missingFamilyChunks{std::make_shared<DatabaseChunkSet>()};
    DatabaseChunkSetPtr _unavailableChunks{std::make_shared<DatabaseChunkSet>()};
    TIMEPOINT _lastAvailabilityUpdate;

    /** Protects _databaseChunkMap, _missingFamilyChunks, _unavailableChunks, _lastChunkMapUpdate, and
     * _lastAvailabilityUpdate.
     */
    mutable VMUTEX _mtx;
};

}  // namespace lsst::qserv::czar

#endif  // LSST_QSERV_CZAR_CZARDATABASECHUNKS_H
