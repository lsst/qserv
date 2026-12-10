// -*- LSST-C++ -*-
/*
 * LSST Data Management System
 * Copyright 2015 AURA/LSST.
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
 * @brief Test SecondaryIndex and IndexMap operations.
 *
 * @author Daniel L. Wang, SLAC
 */

// System headers
#include <algorithm>
#include <iostream>
#include <iterator>
#include <list>
#include <map>
#include <set>
#include <sstream>
#include <string>

// Third-party headers
#include "boost/algorithm/string.hpp"

// Qserv headers
#include "css/StripingParams.h"
#include "global/intTypes.h"
#include "qproc/ChunkSpec.h"
#include "qproc/IndexMap.h"
#include "qproc/SecondaryIndex.h"
#include "query/AreaRestrictor.h"
#include "query/InPredicate.h"
#include "query/SecIdxRestrictor.h"
#include "query/ValueExpr.h"
#include "query/ValueFactor.h"
#include "util/IterableFormatter.h"

// Boost unit test header
#define BOOST_TEST_MODULE IndexMap
#include <boost/test/unit_test.hpp>

namespace test = boost::test_tools;

using namespace lsst::qserv;

using lsst::qserv::IntVector;
using lsst::qserv::qproc::ChunkSpec;
using lsst::qserv::qproc::ChunkSpecVector;
using lsst::qserv::qproc::SecondaryIndex;

namespace {

std::set<std::pair<int, int>> subChunks(ChunkSpecVector const& specs) {
    std::set<std::pair<int, int>> ids;
    for (auto const& spec : specs) {
        for (auto subChunk : spec.subChunks) ids.emplace(spec.chunkId, subChunk);
    }
    return ids;
}

}  // namespace

struct Fixture {
    Fixture(void) : si() {}

    ~Fixture(void) {};

    SecondaryIndex si;
    // TODO: IndexMap with fake secondary index: see DM-4047
    // TODO: 2+ StripingParams sets.
};

////////////////////////////////////////////////////////////////////////
// SecondaryIndex and IndexMap test suite
////////////////////////////////////////////////////////////////////////
BOOST_FIXTURE_TEST_SUITE(Suite, Fixture)

BOOST_AUTO_TEST_CASE(SecLookup) {
    std::vector<std::string> vals = {"111", "112", "113"};
    std::vector<std::shared_ptr<query::ValueExpr>> inCandidates = {
            query::ValueExpr::newSimple(query::ValueFactor::newConstFactor("386950783579546")),
            query::ValueExpr::newSimple(query::ValueFactor::newConstFactor("386942193651348"))};
    auto inPredicate = std::make_shared<query::InPredicate>(
            query::ValueExpr::newColumnExpr("LSST", "Object", "", "objectId"), inCandidates, false);
    ChunkSpecVector csv = si.lookup({std::make_shared<query::SecIdxInRestrictor>(inPredicate)});
    // Verify the values produced by the SecondaryIndex FakeBackend...
    // (The only thing this really verifies is that a secondary index restrictor instance was passed in to
    // the lookup function.)
    BOOST_CHECK_EQUAL(csv.size(), 3u);
    BOOST_CHECK_EQUAL(csv[0], ChunkSpec(100, {1, 2, 3}));
    BOOST_CHECK_EQUAL(csv[1], ChunkSpec(101, {1, 2, 3}));
    BOOST_CHECK_EQUAL(csv[2], ChunkSpec(102, {1, 2, 3}));
}

BOOST_AUTO_TEST_CASE(AreaNeighborsDilation) {
    qproc::IndexMap indexMap(css::StripingParams(50, 4, 0, 0.01), std::make_shared<SecondaryIndex>());
    std::vector<std::shared_ptr<query::AreaRestrictor>> areas = {
            std::make_shared<query::AreaRestrictorCircle>("10", "0.5", "0.1"),
            std::make_shared<query::AreaRestrictorBox>("10", "0.4", "10.2", "0.6"),
            std::make_shared<query::AreaRestrictorCircle>("0", "-89.9", "0.05")};
    for (auto const& area : areas) {
        BOOST_TEST_CONTEXT(*area) {
            auto const local = subChunks(indexMap.getChunks({{area, 0.0}}, nullptr));
            auto const dilated = subChunks(indexMap.getChunks({{area, 2.0}}, nullptr));
            BOOST_CHECK_GT(dilated.size(), local.size());
            BOOST_CHECK(std::includes(dilated.begin(), dilated.end(), local.begin(), local.end()));
        }
    }
}

BOOST_AUTO_TEST_CASE(PolygonDilationBounds) {
    qproc::IndexMap indexMap(css::StripingParams(50, 4, 0, 0.01), std::make_shared<SecondaryIndex>());
    auto coverage = [&](std::shared_ptr<query::AreaRestrictor> const& area, double dilationDeg) {
        return subChunks(indexMap.getChunks({{area, dilationDeg}}, nullptr));
    };
    auto includes = [](auto const& outer, auto const& inner) {
        return std::includes(outer.begin(), outer.end(), inner.begin(), inner.end());
    };
    double const radius = 0.1;
    // A long, thin strip along the equator: 10 degrees by 0.01 degrees.
    auto const strip = std::make_shared<query::AreaRestrictorPoly>(
            std::vector<std::string>{"10", "0", "20", "0", "20", "0.01", "10", "0.01"});
    auto const dilated = coverage(strip, radius);
    BOOST_CHECK(includes(dilated, coverage(strip, 0.0)));
    // Points within the dilation radius of the strip, beyond each edge.
    for (auto const& [lon, lat] : std::vector<std::pair<std::string, std::string>>{
                 {"15", "-0.09"}, {"15", "0.1"}, {"9.91", "0.005"}, {"20.09", "0.005"}}) {
        BOOST_TEST_CONTEXT(lon << "," << lat) {
            auto const probe = std::make_shared<query::AreaRestrictorCircle>(lon, lat, "0.001");
            BOOST_CHECK(includes(dilated, coverage(probe, 0.0)));
        }
    }
    auto const boundingBox = std::make_shared<query::AreaRestrictorBox>("10", "0", "20", "0.01");
    auto const boundingCircle = std::make_shared<query::AreaRestrictorCircle>("15", "0.005", "5.001");
    auto const circleCoverage = coverage(boundingCircle, radius);
    BOOST_CHECK(includes(coverage(boundingBox, radius), dilated));
    BOOST_CHECK(includes(circleCoverage, dilated));
    BOOST_CHECK_LT(dilated.size() * 4, circleCoverage.size());
}

BOOST_AUTO_TEST_CASE(IndLookupArea) {
    // Lookup area using IndexMap interface
}

BOOST_AUTO_TEST_CASE(IndLookupPoint) {
    // Lookup specific fake points in the secondary index using IndexMap
    // interface.
}

BOOST_AUTO_TEST_CASE(ChunksAreUnique) {
    // Ensure chunks only appear once in the list for dispatch, even if we have overlapping restrictors.
    qproc::IndexMap indexMap(css::StripingParams(50, 4, 0, 0.1), std::make_shared<SecondaryIndex>());
    query::DispatchAreaVec const areas = {
            {std::make_shared<query::AreaRestrictorBox>("0", "0", "3", "3"), 0.0},
            {std::make_shared<query::AreaRestrictorCircle>("1", "1", "0.5"), 0.0}};
    auto const chunks = indexMap.getChunks(areas, nullptr);
    BOOST_REQUIRE(!chunks.empty());
    std::set<int> chunkIds;
    for (auto const& spec : chunks) {
        BOOST_CHECK_MESSAGE(chunkIds.insert(spec.chunkId).second, "chunk " << spec.chunkId << " repeated");
    }
}

BOOST_AUTO_TEST_SUITE_END()
