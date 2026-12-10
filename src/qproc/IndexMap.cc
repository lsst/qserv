// -*- LSST-C++ -*-
/*
 * LSST Data Management System
 * Copyright 2014-2016 AURA/LSST.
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

/**
 * @file
 *
 * @brief Implementation of IndexMap
 *
 * @author Daniel L. Wang, SLAC
 */

#include "qproc/IndexMap.h"

// System headers
#include <algorithm>
#include <cassert>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <set>
#include <vector>

// Third-party headers
#include "boost/lexical_cast.hpp"

// LSST headers
#include "lsst/log/Log.h"
#include "lsst/sphgeom/Angle.h"
#include "lsst/sphgeom/Box.h"
#include "lsst/sphgeom/Chunker.h"
#include "lsst/sphgeom/Circle.h"
#include "lsst/sphgeom/CompoundRegion.h"

// Qserv headers
#include "global/intTypes.h"
#include "qproc/QueryProcessingError.h"
#include "qproc/SecondaryIndex.h"
#include "query/AreaRestrictor.h"
#include "query/SecIdxRestrictor.h"
#include "util/Bug.h"
#include "util/IterableFormatter.h"

using lsst::sphgeom::Region;
using lsst::sphgeom::SubChunks;

namespace {

typedef std::vector<SubChunks> SubChunksVector;

LOG_LOGGER _log = LOG_GET("lsst.qserv.qproc.IndexMap");

lsst::qserv::qproc::ChunkSpec convertSgSubChunks(SubChunks const& sc) {
    lsst::qserv::qproc::ChunkSpec cs;
    cs.chunkId = sc.chunkId;
    cs.subChunks.resize(sc.subChunkIds.size());
    std::copy(sc.subChunkIds.begin(), sc.subChunkIds.end(), cs.subChunks.begin());
    return cs;
}

/// Dilate `region` by `radiusDeg`. Boxes and circles are dilated exactly. Other shapes are bounded by
/// dilating their bounding box AND circle to handle edge cases like a very long thin polygon.
std::shared_ptr<Region> dilated(Region const& region, double radiusDeg) {
    auto const radius = lsst::sphgeom::Angle::fromDegrees(radiusDeg);
    if (auto const* box = dynamic_cast<lsst::sphgeom::Box const*>(&region)) {
        return std::make_shared<lsst::sphgeom::Box>(box->dilatedBy(radius));
    }
    if (auto const* circle = dynamic_cast<lsst::sphgeom::Circle const*>(&region)) {
        return std::make_shared<lsst::sphgeom::Circle>(circle->dilatedBy(radius));
    }
    std::vector<std::unique_ptr<Region>> bounds;
    bounds.push_back(std::make_unique<lsst::sphgeom::Box>(region.getBoundingBox().dilatedBy(radius)));
    bounds.push_back(std::make_unique<lsst::sphgeom::Circle>(region.getBoundingCircle().dilatedBy(radius)));
    return std::make_shared<lsst::sphgeom::IntersectionRegion>(std::move(bounds));
}

}  // anonymous namespace

namespace lsst::qserv::qproc {

typedef std::vector<std::shared_ptr<Region>> RegionPtrVector;

////////////////////////////////////////////////////////////////////////
// IndexMap::PartitioningMap definition and implementation
////////////////////////////////////////////////////////////////////////
class IndexMap::PartitioningMap {
public:
    class NoRegion : public std::invalid_argument {
    public:
        NoRegion() : std::invalid_argument("No region specified") {}
    };
    explicit PartitioningMap(css::StripingParams const& sp) {
        _chunker = std::make_shared<lsst::sphgeom::Chunker>(sp.stripes, sp.subStripes);
    }
    /// @return un-canonicalized vector<SubChunks> of concatenated region
    /// results. Regions are assumed to be joined by implicit "OR" and not "AND"
    /// Throws NoRegion if no region is passed.
    SubChunksVector getIntersect(RegionPtrVector const& rv) {
        SubChunksVector scv;
        bool hasRegion = false;
        for (RegionPtrVector::const_iterator i = rv.begin(), e = rv.end(); i != e; ++i) {
            if (*i) {
                SubChunksVector area = getCoverage(**i);
                scv.insert(scv.end(), area.begin(), area.end());
                hasRegion = true;
            } else {
                // Ignore null-regions
                continue;
            }
        }
        if (!hasRegion) {
            throw NoRegion();
        }
        return scv;
    }

    inline SubChunksVector getCoverage(Region const& r) { return _chunker->getSubChunksIntersecting(r); }
    ChunkSpecVector getAllChunks() const {
        Int32Vector allChunks = _chunker->getAllChunks();
        ChunkSpecVector csv;
        csv.reserve(allChunks.size());
        for (IntVector::const_iterator i = allChunks.begin(), e = allChunks.end(); i != e; ++i) {
            csv.push_back(ChunkSpec(*i, _chunker->getAllSubChunks(*i)));
        }
        return csv;
    }

private:
    std::shared_ptr<lsst::sphgeom::Chunker> _chunker;
};

////////////////////////////////////////////////////////////////////////
// IndexMap implementation
////////////////////////////////////////////////////////////////////////
IndexMap::IndexMap(css::StripingParams const& sp, std::shared_ptr<SecondaryIndex> si)
        : _pm(std::make_shared<PartitioningMap>(sp)), _si(si) {}

// Compute the chunks list for the whole partitioning scheme
ChunkSpecVector IndexMap::getAllChunks() { return _pm->getAllChunks(); }

//  Compute chunks coverage of spatial and secondary index restrictors
ChunkSpecVector IndexMap::getChunks(query::DispatchAreaVec const& dispatchAreas,
                                    query::SecIdxRestrictorVecPtr const& secIdxRestrictors) {
    // Secondary Index lookups
    if (!_si) {
        throw util::Bug(ERR_LOC, "Invalid SecondaryIndex in IndexMap. Check IndexMap(...)");
    }
    ChunkSpecVector indexSpecs;
    bool hasIndex = true;
    bool hasRegion = true;
    if (secIdxRestrictors != nullptr) {
        indexSpecs = _si->lookup(*secIdxRestrictors);
        LOGS(_log, LOG_LVL_TRACE, "Index specs: " << util::printable(indexSpecs));
    } else {
        hasIndex = false;
    }

    // Spatial area lookups
    RegionPtrVector rv;
    for (auto const& [restrictor, dilationDeg] : dispatchAreas) {
        auto region = restrictor->getRegion();
        if (dilationDeg > 0.0) {
            region = dilated(*region, dilationDeg);
            LOGS(_log, LOG_LVL_DEBUG, "Area " << *restrictor << " dilated by " << dilationDeg << " degrees");
        }
        rv.push_back(region);
    }
    SubChunksVector scv;
    try {
        scv = _pm->getIntersect(rv);
    } catch (PartitioningMap::NoRegion& e) {
        hasRegion = false;
    } catch (std::invalid_argument& a) {
        throw QueryProcessingError(a.what());
    } catch (std::runtime_error& e) {
        throw QueryProcessingError(e.what());
    }
    ChunkSpecVector regionSpecs;
    std::transform(scv.begin(), scv.end(), std::back_inserter(regionSpecs), convertSgSubChunks);
    LOGS(_log, LOG_LVL_TRACE, "indexSpecs subChunks " << util::printable(indexSpecs));
    LOGS(_log, LOG_LVL_TRACE, "regionSpecs subChunks " << util::printable(regionSpecs));

    // FIXME: Index and spatial lookup are supported in AND format only right now.
    if (hasIndex && hasRegion) {
        // Perform AND with index and spatial
        normalize(indexSpecs);
        normalize(regionSpecs);
        intersectSorted(indexSpecs, regionSpecs);
        LOGS(_log, LOG_LVL_TRACE, "merged subChunks=" << util::printable(regionSpecs));
        return indexSpecs;
    } else if (hasIndex) {
        return indexSpecs;
    } else if (hasRegion) {
        normalize(regionSpecs);  // remove any duplicates from overlapping regions
        return regionSpecs;
    } else {
        return getAllChunks();
    }
}

}  // namespace lsst::qserv::qproc
