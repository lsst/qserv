// -*- LSST-C++ -*-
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

/**
 * @file
 *
 * @brief Test C++ parsing and query analysis logic.
 *
 * Note: All tests should have been migrated to the current parsing model.
 * 5 test cases should fail with the current state of functionality.
 *
 * @author Daniel L. Wang, SLAC
 */

// System headers
#include <algorithm>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

// Boost unit test header
#define BOOST_TEST_MODULE QueryAnalysis
#include <boost/test/data/test_case.hpp>
#include <boost/test/unit_test.hpp>

// Qserv headers
#include "ccontrol/HyriseAdapter.h"
#include "ccontrol/ParseException.h"
#include "css/CssAccess.h"
#include "css/KvInterface.h"
#include "qana/MatchEquiJoinRewrite.h"
#include "qproc/ChunkQuerySpec.h"
#include "qproc/ChunkSpec.h"
#include "qproc/IndexMap.h"
#include "qproc/QuerySession.h"
#include "qproc/SecondaryIndex.h"
#include "query/AreaRestrictor.h"
#include "query/ColumnRef.h"
#include "query/CompPredicate.h"
#include "query/FromList.h"
#include "query/JoinRef.h"
#include "query/QueryContext.h"
#include "query/SecIdxRestrictor.h"
#include "query/SelectStmt.h"
#include "query/ValueExpr.h"
#include "sql/SqlConfig.h"
#include "tests/QueryAnaFixture.h"

using lsst::qserv::ccontrol::HyriseAdapter;
using lsst::qserv::qana::forceMatchEquiJoinRewrite;
using lsst::qserv::qproc::ChunkQuerySpec;
using lsst::qserv::qproc::ChunkSpec;
using lsst::qserv::qproc::QuerySession;
using lsst::qserv::query::AreaRestrictor;
using lsst::qserv::query::AreaRestrictorBox;
using lsst::qserv::query::AreaRestrictorCircle;
using lsst::qserv::query::AreaRestrictorEllipse;
using lsst::qserv::query::AreaRestrictorPoly;
using lsst::qserv::query::ColumnRef;
using lsst::qserv::query::QueryContext;
using lsst::qserv::query::SecIdxCompRestrictor;
using lsst::qserv::query::SelectStmt;
using lsst::qserv::sql::SqlConfig;
using lsst::qserv::tests::QueryAnaFixture;

namespace {
char const* const NOT_EVALUABLE_MSG =
        "AnalysisError:Query involves "
        "partitioned table joins that Qserv does not know how to evaluate "
        "using only partition-local data";

char const* const OUTER_SPATIAL_MSG =
        "AnalysisError:Cannot safely evaluate this combination of outer and spatial joins";

/// @brief Verify that a lookup on a table read with overlap is dilated for dispatch
void checkDilatedDispatch(QuerySession& qs, double dilationDeg) {
    auto const& dispatchSecIdx = qs.getDispatchSecIdx();
    BOOST_REQUIRE_EQUAL(dispatchSecIdx.size(), 1U);
    BOOST_CHECK_CLOSE(dispatchSecIdx.front().dilationDeg, dilationDeg, 1e-9);
    auto secondaryIndex = std::make_shared<lsst::qserv::qproc::SecondaryIndex>();
    lsst::qserv::qproc::IndexMap indexMap(qs.getDbStriping(), secondaryIndex);
    auto const local = indexMap.getChunks({}, {{dispatchSecIdx.front().restrictor, 0.0}}, true);
    qs.setupChunking(secondaryIndex);
    auto const chunks = qs.getChunksCopy();
    BOOST_CHECK_LT(chunks.size(), indexMap.getAllChunks().size());
    // Every chunk the undilated lookup selects is still dispatched unless empty
    auto const emptyChunks = qs.getEmptyChunks();
    for (auto const& spec : local) {
        if (emptyChunks && emptyChunks->count(spec.chunkId) != 0) continue;
        BOOST_CHECK(std::any_of(chunks.begin(), chunks.end(),
                                [&](auto const& chunk) { return chunk.chunkId == spec.chunkId; }));
    }
}
}  // namespace
////////////////////////////////////////////////////////////////////////
// CppParser basic tests
////////////////////////////////////////////////////////////////////////
BOOST_FIXTURE_TEST_SUITE(CppParser, QueryAnaFixture)

BOOST_AUTO_TEST_CASE(TrivialSub) {
    std::string stmt = "SELECT * FROM Object WHERE someField > 5.0;";
    std::string expected =
            "SELECT * FROM `LSST`.`Object_100` AS `LSST.Object` WHERE "
            "`LSST.Object`.`someField`>5.0";
    BOOST_CHECK(qsTest.css);
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"someField"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    BOOST_CHECK(!context->secIdxRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(!ss.hasGroupBy());
    BOOST_CHECK(!context->needsMerge);

    std::string parallel = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(expected, parallel);
}

BOOST_AUTO_TEST_CASE(NoContext) {
    std::string stmt = "SELECT * FROM LSST.Object WHERE someField > 5.0;";
    qsTest.defaultDb = "";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"someField"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    // SelectStmt const& ss = qs->getStmt();
}

BOOST_AUTO_TEST_CASE(NoSub) {
    std::string stmt = "SELECT * FROM Filter WHERE filterId=4;";
    std::string goodRes = "SELECT * FROM `LSST`.`Filter` AS `LSST.Filter` WHERE `LSST.Filter`.`filterId`=4";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Filter", {"filterId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    BOOST_CHECK(!context->areaRestrictors);
    BOOST_CHECK(!context->secIdxRestrictors);
    BOOST_CHECK(!context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(!ss.hasGroupBy());
    BOOST_CHECK(!context->needsMerge);
    std::string parallel = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(goodRes, parallel);
}

BOOST_AUTO_TEST_CASE(Limit) {
    std::string stmt =
            "select * from LSST.Object WHERE ra_PS BETWEEN 150 AND 150.2 and decl_PS between 1.6 and 1.7 "
            "limit 2;";

    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    BOOST_CHECK(!context->secIdxRestrictors);
    if (context->secIdxRestrictors) {
        auto r = context->secIdxRestrictors->front();
        std::cout << "front restr is " << *r << "\n";
    }

    BOOST_CHECK_EQUAL(ss.getLimit(), 2);
}

BOOST_AUTO_TEST_CASE(OrderBy) {
    std::string stmt =
            "select objectId from LSST.Object WHERE ra_PS BETWEEN 150 AND 150.2 and decl_PS between 1.6 and "
            "1.7 ORDER BY objectId;";

    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS", "objectId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    BOOST_CHECK(!context->secIdxRestrictors);
    BOOST_REQUIRE(ss.hasOrderBy());
    // TODO add testing of order-by clause
    // OrderByClause const& oc = ss->getOrderBy();
}

BOOST_AUTO_TEST_CASE(RestrictorBox) {
    std::string stmt = "select * from Object where qserv_areaspec_box(0,0,1,1);";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_REQUIRE(context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
    BOOST_REQUIRE(context->areaRestrictors->front());
    auto restrictor = context->areaRestrictors->front();
    BOOST_REQUIRE(restrictor);
    BOOST_CHECK_EQUAL(*restrictor, AreaRestrictorBox("0", "0", "1", "1"));
    BOOST_CHECK(!context->needsMerge);
    BOOST_CHECK(!context->hasSubChunks());
}

BOOST_AUTO_TEST_CASE(RestrictorWithOr) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT o.objectIdObjTest FROM Object o WHERE qserv_areaspec_box(0,0,1,1) "
            "AND (o.objectIdObjTest=1 OR o.objectIdObjTest=2)");
    BOOST_REQUIRE(qs->getError().empty());
    auto const ctx = qs->dbgGetContext();
    BOOST_REQUIRE(ctx->areaRestrictors);
    BOOST_CHECK_EQUAL(ctx->areaRestrictors->size(), 1U);
    BOOST_CHECK(!ctx->secIdxRestrictors || ctx->secIdxRestrictors->empty());
    BOOST_CHECK_EQUAL(queryAnaHelper.buildFirstParallelQuery(false),
                      "SELECT `o`.`objectIdObjTest` AS `o.objectIdObjTest` "
                      "FROM `LSST`.`Object_100` AS `o` WHERE "
                      "scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,0,0,1,1)=1 "
                      "AND (`o`.`objectIdObjTest`=1 OR `o`.`objectIdObjTest`=2)");
}

BOOST_AUTO_TEST_CASE(RestrictorJoinedToUnpartitionedTable) {
    // Chunked table joined to an unpartitioned table that is first in the FROM-list.
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Filter", {"filterId"}}, {"Source", {"filterId", "sourceIdSourceTest"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT s.sourceIdSourceTest FROM Filter f JOIN Source s ON s.filterId = f.filterId "
            "WHERE qserv_areaspec_box(0,0,1,1)");
    BOOST_REQUIRE_MESSAGE(qs->getError().empty(), qs->getError());
    auto const ctx = qs->dbgGetContext();
    BOOST_REQUIRE(ctx->areaRestrictors);
    BOOST_CHECK_EQUAL(ctx->areaRestrictors->size(), 1U);
    BOOST_CHECK_EQUAL(queryAnaHelper.buildFirstParallelQuery(false),
                      "SELECT `s`.`sourceIdSourceTest` AS `s.sourceIdSourceTest` "
                      "FROM `LSST`.`Filter` AS `f` JOIN `LSST`.`Source_100` AS `s` "
                      "ON `s`.`filterId`=`f`.`filterId` WHERE "
                      "scisql_s2PtInBox(`s`.`raObjectTest`,`s`.`declObjectTest`,0,0,1,1)=1");
}

BOOST_AUTO_TEST_CASE(NullSupplyingJoinOperands) {
    using namespace lsst::qserv;
    using query::JoinRef;
    using query::TableRef;
    // Check both (a JOIN b) JOIN c and a JOIN (b JOIN c) for every join combination.
    for (auto first :
         {JoinRef::DEFAULT, JoinRef::INNER, JoinRef::CROSS, JoinRef::LEFT, JoinRef::RIGHT, JoinRef::FULL}) {
        for (auto second : {JoinRef::DEFAULT, JoinRef::INNER, JoinRef::CROSS, JoinRef::LEFT, JoinRef::RIGHT,
                            JoinRef::FULL}) {
            for (bool nested : {false, true}) {
                BOOST_TEST_CONTEXT("first=" << first << " second=" << second << " nested=" << nested) {
                    auto a = std::make_shared<TableRef>("db", "Object", "a");
                    auto b = std::make_shared<TableRef>("db", "Object", "b");
                    auto c = std::make_shared<TableRef>("db", "Object", "c");
                    auto independent = std::make_shared<TableRef>("db", "Object", "independent");
                    a->addJoin(std::make_shared<JoinRef>(b, first, false, nullptr));
                    (nested ? b : a)->addJoin(std::make_shared<JoinRef>(c, second, false, nullptr));
                    query::FromList const from(
                            std::make_shared<query::TableRefList>(query::TableRefList{independent, a}));
                    auto const result = from.findNullSupplyingTables();
                    bool const firstLeft = first == JoinRef::RIGHT || first == JoinRef::FULL;
                    bool const firstRight = first == JoinRef::LEFT || first == JoinRef::FULL;
                    bool const secondLeft = second == JoinRef::RIGHT || second == JoinRef::FULL;
                    bool const secondRight = second == JoinRef::LEFT || second == JoinRef::FULL;
                    BOOST_CHECK_EQUAL(result.contains(a.get()), firstLeft || (!nested && secondLeft));
                    BOOST_CHECK_EQUAL(result.contains(b.get()), firstRight || secondLeft);
                    BOOST_CHECK_EQUAL(result.contains(c.get()), secondRight || (nested && firstRight));
                    BOOST_CHECK(!result.contains(independent.get()));
                }
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(NullSupplyingEmptyAndInvalidInputs) {
    using namespace lsst::qserv;
    query::FromList const missing(nullptr);
    BOOST_CHECK_THROW(missing.findNullSupplyingTables(), std::logic_error);
    auto tables = std::make_shared<query::TableRefList>();
    query::FromList const from(tables);
    BOOST_CHECK(from.findNullSupplyingTables().empty());
    tables->push_back(nullptr);
    BOOST_CHECK_THROW(from.findNullSupplyingTables(), std::logic_error);
    auto table = std::make_shared<query::TableRef>("db", "Object", "o");
    tables->front() = table;
    BOOST_CHECK(from.findNullSupplyingTables().empty());
    table->addJoin(std::make_shared<query::JoinRef>(nullptr, query::JoinRef::LEFT, false, nullptr));
    BOOST_CHECK_THROW(from.findNullSupplyingTables(), std::logic_error);
}

BOOST_AUTO_TEST_CASE(RestrictorSkipsNullSupplyingTables) {
    // An areaspec on the NULL-supplying side would drop the unmatched rows
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest"}}}}}));
    for (auto const& from : {"Object o LEFT JOIN Source s ON o.objectIdObjTest = s.objectIdSourceTest",
                             "Source s RIGHT JOIN Object o ON o.objectIdObjTest = s.objectIdSourceTest"}) {
        BOOST_TEST_CONTEXT(from) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, std::string("SELECT o.objectIdObjTest FROM ") +
                                                                       from +
                                                                       " WHERE qserv_areaspec_box(0,0,1,1)");
            BOOST_REQUIRE_MESSAGE(qs->getError().empty(), qs->getError());
            auto const sql = queryAnaHelper.buildFirstParallelQuery(false);
            BOOST_CHECK(sql.find("scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,0,0,1,1)=1") !=
                        std::string::npos);
            BOOST_CHECK(sql.find("`s`.`raObjectTest`") == std::string::npos);
        }
    }

    // A RIGHT JOIN can supply NULLs for every table joined before it
    auto qs = queryAnaHelper.buildQuerySession(qsTest,
                                               "SELECT o2.objectIdObjTest FROM Object o JOIN Source s ON "
                                               "o.objectIdObjTest = s.objectIdSourceTest "
                                               "RIGHT JOIN Object o2 ON o2.objectIdObjTest = "
                                               "o.objectIdObjTest WHERE qserv_areaspec_box(0,0,1,1)");
    BOOST_REQUIRE_MESSAGE(qs->getError().empty(), qs->getError());
    auto const sql = queryAnaHelper.buildFirstParallelQuery(false);
    BOOST_CHECK(sql.find("scisql_s2PtInBox(`o2`.`ra_Test`,`o2`.`decl_Test`,0,0,1,1)=1") != std::string::npos);
    BOOST_CHECK(sql.find("`o`.`ra_Test`") == std::string::npos);
    BOOST_CHECK(sql.find("`s`.`raObjectTest`") == std::string::npos);
}

BOOST_AUTO_TEST_CASE(RestrictorSkipsTablesWithoutSpatialColumns) {
    // Source2 has no spatial columns, so only the director should have an areaspec applied
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}, {"Source2", {"objectIdObjTest"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest,
                                               "SELECT c.objectIdObjTest FROM Object o JOIN Source2 c "
                                               "USING (objectIdObjTest) WHERE qserv_areaspec_box(0,0,1,1)");
    BOOST_REQUIRE_MESSAGE(qs->getError().empty(), qs->getError());
    auto const sql = queryAnaHelper.buildFirstParallelQuery(false);
    BOOST_CHECK(sql.find("scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,0,0,1,1)=1") != std::string::npos);
    BOOST_CHECK(sql.find("`c`.``") == std::string::npos);

    qs = queryAnaHelper.buildQuerySession(
            qsTest, "SELECT c.objectIdObjTest FROM Source2 c WHERE qserv_areaspec_box(0,0,1,1)", true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:qserv_areaspec_* requires a partitioned table with spatial columns.");

    qs = queryAnaHelper.buildQuerySession(qsTest,
                                          "SELECT c.objectIdObjTest FROM Source2 c LEFT JOIN Object o "
                                          "USING (objectIdObjTest) WHERE qserv_areaspec_box(0,0,1,1)",
                                          true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:qserv_areaspec_* requires a partitioned table with spatial columns.");
}

BOOST_AUTO_TEST_CASE(RestrictorRejectsOnlyNullSupplyingTables) {
    // With every partitioned table NULL-supplying, no table would filter rows by the area.
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Filter", {"filterId"}},
               {"Source", {"filterId", "sourceId", "raObjectTest", "declObjectTest"}}}}}));
    std::string const expected =
            "AnalysisError:qserv_areaspec_* cannot apply to the right side of a LEFT JOIN or left side of a "
            "RIGHT JOIN.";
    for (auto const& stmt : {"SELECT s.sourceId FROM Filter f LEFT JOIN Source s ON s.filterId = f.filterId "
                             "WHERE qserv_areaspec_box(0,0,1,1)",
                             "SELECT s.sourceId FROM Source s RIGHT JOIN Filter f ON s.filterId = f.filterId "
                             "WHERE qserv_areaspec_box(0,0,1,1)"}) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
            BOOST_CHECK_EQUAL(qs->getError(), expected);
        }
    }
}

BOOST_AUTO_TEST_CASE(RestrictorNeighborCount) {
    std::string stmt =
            "select count(*) from Object as o1, Object as o2 "
            "where qserv_areaspec_box(6,6,7,7) AND rFlux_PS<0.005 AND "
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) < 0.001;";
    std::string expected_100_subchunk_core =
            "SELECT count(*) AS `QS1_COUNT` FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS "
            "`o1`,`Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o2` "
            "WHERE scisql_s2PtInBox(`o1`.`ra_Test`,`o1`.`decl_Test`,6,6,7,7)=1 AND "
            "scisql_s2PtInBox(`o2`.`ra_Test`,`o2`.`decl_Test`,6,6,7,7)=1 AND "
            "`o1`.`rFlux_PS`<0.005 AND "
            "scisql_angSep(`o1`.`ra_Test`,`o1`.`decl_Test`,`o2`.`ra_Test`,`o2`.`decl_Test`)<0.001";
    std::string expected_100_subchunk_overlap =
            "SELECT count(*) AS `QS1_COUNT` FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS "
            "`o1`,`Subchunks_LSST_100`.`ObjectFullOverlap_100_%S\007S%` AS `o2` "
            "WHERE scisql_s2PtInBox(`o1`.`ra_Test`,`o1`.`decl_Test`,6,6,7,7)=1 "
            "AND scisql_s2PtInBox(`o2`.`ra_Test`,`o2`.`decl_Test`,6,6,7,7)=1 "
            "AND `o1`.`rFlux_PS`<0.005 AND "
            "scisql_angSep(`o1`.`ra_Test`,`o1`.`decl_Test`,`o2`.`ra_Test`,`o2`.`decl_Test`)<0.001";

    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"rFlux_PS", "ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);

    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_REQUIRE(context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
    auto restrictorFunc = context->areaRestrictors->front();
    BOOST_REQUIRE(restrictorFunc != nullptr);
    BOOST_CHECK_EQUAL(*restrictorFunc, AreaRestrictorBox("6", "6", "7", "7"));
    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto i = qs->cQueryBegin();
    auto e = qs->cQueryEnd();
    BOOST_REQUIRE(i != e);
    auto queryTemplates = qs->makeQueryTemplates();
    auto first = qs->buildChunkQuerySpec(queryTemplates, *i);
    int numQueries = first->queries->getTemplates().size();
    BOOST_CHECK_EQUAL(numQueries, 2);
    BOOST_REQUIRE(numQueries > 0);
    // DEBUG
    // std::copy(first.queries.begin(), first.queries.end(), std::ostream_iterator<std::string>(std::cout,
    // "\n\n"));
    BOOST_CHECK_EQUAL(first->queries->getTemplates()[0], expected_100_subchunk_core);
    BOOST_REQUIRE(numQueries > 1);
    BOOST_CHECK_EQUAL(first->queries->getTemplates()[1], expected_100_subchunk_overlap);
    BOOST_REQUIRE_EQUAL(first->subChunkIds.size(), 3u);
    BOOST_CHECK_EQUAL(first->subChunkIds[0], 100000);
    BOOST_CHECK_EQUAL(first->subChunkIds[1], 100010);
    BOOST_CHECK_EQUAL(first->subChunkIds[2], 100020);
}

BOOST_AUTO_TEST_CASE(Triple) {
    std::string stmt =
            "select * from LSST.Object as o1, LSST.Object as o2, LSST.Source "
            "where o1.id != o2.id and "
            "0.024 > scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) and "
            "Source.objectIdSourceTest=o2.objectIdObjTest;";
    std::string expected =
            "SELECT * FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS "
            "`o1`,`Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o2`,`LSST`.`Source_100` AS `LSST.Source` "
            "WHERE `o1`.`id`<>`o2`.`id` AND "
            "0.024>scisql_angSep(`o1`.`ra_Test`,`o1`.`decl_Test`,`o2`.`ra_Test`,`o2`.`decl_Test`) AND "
            "`LSST.Source`.`objectIdSourceTest`=`o2`.`objectIdObjTest`";

    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"id", "ra_Test", "decl_Test", "objectIdObjTest"}},
                                             {"Source", {"objectIdSourceTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    // SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    std::string parallel = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(parallel, expected);
    auto first = qs->buildChunkQuerySpec(qs->makeQueryTemplates(), *qs->cQueryBegin());
    BOOST_REQUIRE_EQUAL(first->subChunkIds.size(), 3u);
    BOOST_CHECK_EQUAL(first->subChunkIds[0], 100000);
    BOOST_CHECK_EQUAL(first->subChunkIds[1], 100010);
    BOOST_CHECK_EQUAL(first->subChunkIds[2], 100020);
}

BOOST_AUTO_TEST_CASE(BadDbAccess) {
    std::string stmt =
            "select count(*) from Bad.Object as o1, Object o2 where qserv_areaspec_box(6,6,7,7) AND o1.ra_PS "
            "between 6 and 7 and o1.decl_PS between 6 and 7 ;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    // the actual error will contain more than this, it will be similar to the following:
    // "NoSuchDb:No such database: Bad [in function listColumns at core/modules/sql/MockSql.h:104"
    // but it's not important to check the file or line number - we just need to check the general error info
    // is correct.
    char expectedErr[] = "NoSuchDb(sql):No such database: Bad";
    BOOST_CHECK(qs->getError().find(expectedErr) != std::string::npos);
}

struct ScisqlRestrictorTestCaseData {
    ScisqlRestrictorTestCaseData(std::string const& stmt_, std::string const& expectedStmt_,
                                 std::shared_ptr<AreaRestrictor> const& expectedRestrictor_)
            : stmt(stmt_), expectedStmt(expectedStmt_), expectedRestrictor(expectedRestrictor_) {}

    std::string stmt;
    std::string expectedStmt;
    std::shared_ptr<AreaRestrictor> expectedRestrictor;
};

std::ostream& operator<<(std::ostream& os, ScisqlRestrictorTestCaseData const& i) {
    os << "ScisqlRestrictorTestCaseData(" << i.stmt << "...)";
    return os;
}

std::vector<std::string> const polyArgs = {"1.0", "3.0", "1.5", "2.0", "2.0", "4.0"};

static const std::vector<ScisqlRestrictorTestCaseData> SCISQL_RESTRICTOR_TEST_CASE_DATA = {
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_s2PtInBox(o.ra_Test, o.decl_Test, 2, 2, 3, 3)=1 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,2,2,3,3)=1 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorBox>("2", "2", "3", "3")),

        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_s2PtInCircle(o.ra_Test, o.decl_Test, 1, 1, 1.3) = 1 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_s2PtInCircle(`o`.`ra_Test`,`o`.`decl_Test`,1,1,1.3)=1 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorCircle>("1", "1", "1.3")),

        // "<=>" (null-safe equality) is equivalent to "=" here since scisql_s2PtInCircle() never
        // evaluates to NULL.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_s2PtInCircle(o.ra_Test, o.decl_Test, 1, 1, 1.3) <=> 1 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_s2PtInCircle(`o`.`ra_Test`,`o`.`decl_Test`,1,1,1.3)<=>1 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorCircle>("1", "1", "1.3")),

        // The partitioning columns of a chunked child table are also usable as an area restrictor.
        ScisqlRestrictorTestCaseData(
                "select * from LSST.Object o, Source s "
                "WHERE scisql_s2PtInCircle(s.raObjectTest, s.declObjectTest, 1, 1, 1.3) = 1 "
                "AND o.objectIdObjTest = s.objectIdSourceTest;",
                "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                "WHERE scisql_s2PtInCircle(`s`.`raObjectTest`,`s`.`declObjectTest`,1,1,1.3)=1 "
                "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                std::make_shared<AreaRestrictorCircle>("1", "1", "1.3")),

        ScisqlRestrictorTestCaseData(
                "select * from LSST.Object o, Source s "
                "WHERE scisql_s2PtInEllipse(ra_Test, decl_Test, 1.2, 3.2, 2500, 1500, 0.2) = 1 "
                "AND o.objectIdObjTest = s.objectIdSourceTest;",
                "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                "WHERE scisql_s2PtInEllipse(`o`.`ra_Test`,`o`.`decl_Test`,1.2,3.2,2500,1500,0.2)=1 "
                "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                std::make_shared<AreaRestrictorEllipse>("1.2", "3.2", "2500", "1500", "0.2")),

        ScisqlRestrictorTestCaseData(
                "select * from LSST.Object o, Source s "
                "WHERE scisql_s2PtInCPoly(ra_Test, decl_Test, 1.0, 3.0, 1.5, 2.0, 2.0, 4.0) = 1 "
                "AND o.objectIdObjTest = s.objectIdSourceTest;",
                "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                "WHERE scisql_s2PtInCPoly(`o`.`ra_Test`,`o`.`decl_Test`,1.0,3.0,1.5,2.0,2.0,4.0)=1 "
                "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                std::make_shared<AreaRestrictorPoly>(polyArgs)),

        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_s2PtInBox(o.ra_Test, o.decl_Test, 2, 2, 3, 3)=1 "
                                     "AND scisql_s2PtInBox(s.ra_Test, s.decl_Test, 2, 2, 3, 3)=1 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,2,2,3,3)=1 "
                                     "AND scisql_s2PtInBox(`s`.`ra_Test`,`s`.`decl_Test`,2,2,3,3)=1 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),  // There should not be any qserv area restrictor, because
                                                // there are 2 scisql_s2Pt... funcs in the query.

        // scisql_angSep(lon, lat, centerLon, centerLat) < radius, with the constant center on the right,
        // is equivalent to scisql_s2PtInCircle(lon, lat, centerLon, centerLat, radius) = 1.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(o.ra_Test, o.decl_Test, 55.5, -30.2) < 0.05 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,55.5,-30.2)<0.05 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorCircle>("55.5", "-30.2", "0.05")),

        // Same as above, but with the constant center on the left (scisql_angSep is symmetric in its two
        // coordinate pairs) and an inclusive upper bound.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(55.5, -30.2, o.ra_Test, o.decl_Test) <= 0.05 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(55.5,-30.2,`o`.`ra_Test`,`o`.`decl_Test`)<=0.05 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorCircle>("55.5", "-30.2", "0.05")),

        // Same bound, but written with the radius on the left (radius > angSep(...)); the operator must be
        // mirrored to recognize this as the same upper bound as scisql_angSep(...) < radius.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE 0.05 > scisql_angSep(o.ra_Test, o.decl_Test, 55.5, -30.2) "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE 0.05>scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,55.5,-30.2) "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     std::make_shared<AreaRestrictorCircle>("55.5", "-30.2", "0.05")),

        // scisql_angSep(...) > radius is a lower bound: it selects points outside the cone, which is not
        // expressible as a single area restrictor, so no restrictor should be produced.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(o.ra_Test, o.decl_Test, 55.5, -30.2) > 0.05 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,55.5,-30.2)>0.05 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),

        // Neither coordinate pair is constant, so this describes a spatial join, not an area restrictor;
        // no restrictor should be produced (RelationGraph handles join predicates separately).
        ScisqlRestrictorTestCaseData(
                "select * from LSST.Object o, Source s "
                "WHERE scisql_angSep(o.ra_Test, o.decl_Test, o.ra_Test, o.decl_Test) < 0.05 "
                "AND o.objectIdObjTest = s.objectIdSourceTest;",
                "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                "WHERE scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,`o`.`ra_Test`,`o`.`decl_Test`)<0.05 "
                "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                nullptr),

        // Both coordinate pairs are constant, so there is no way to tell which one is the center;
        // no restrictor should be produced.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(1, 1, 55.5, -30.2) < 0.05 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(1,1,55.5,-30.2)<0.05 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),

        // scisql_s2PtInCircle(...) = 0 selects points OUTSIDE the circle, so it must not be treated as an
        // area restrictor.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_s2PtInCircle(o.ra_Test, o.decl_Test, 1, 1, 1.3) = 0 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_s2PtInCircle(`o`.`ra_Test`,`o`.`decl_Test`,1,1,1.3)=0 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),

        // One scisql_angSep() area constraint and one scisql_s2PtInCircle() area constraint together are
        // ambiguous; no restrictor should be produced.
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(o.ra_Test, o.decl_Test, 55.5, -30.2) < 0.05 "
                                     "AND scisql_s2PtInCircle(s.ra_Test, s.decl_Test, 1, 1, 1.3) = 1 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,55.5,-30.2)<0.05 "
                                     "AND scisql_s2PtInCircle(`s`.`ra_Test`,`s`.`decl_Test`,1,1,1.3)=1 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),

        // Reject out of range literals to avoid producing an infinite radius
        ScisqlRestrictorTestCaseData("select * from LSST.Object o, Source s "
                                     "WHERE scisql_angSep(o.ra_Test, o.decl_Test, 55.5, -30.2) < 1e400 "
                                     "AND o.objectIdObjTest = s.objectIdSourceTest;",
                                     "SELECT * FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
                                     "WHERE scisql_angSep(`o`.`ra_Test`,`o`.`decl_Test`,55.5,-30.2)<1e400 "
                                     "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`",
                                     nullptr),
};

// Test that scisql area restrictors are translated into qserv_area_restrictors properly.
BOOST_DATA_TEST_CASE(ObjectSourceJoin_ScisqlRestrictor, SCISQL_RESTRICTOR_TEST_CASE_DATA, queryData) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source",
                {"objectIdSourceTest", "ra_Test", "decl_Test", "raObjectTest", "declObjectTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, queryData.stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    if (nullptr != queryData.expectedRestrictor) {
        BOOST_REQUIRE(context->areaRestrictors);
        BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
        auto restrictorFunc = context->areaRestrictors->front();

        std::ostringstream os1, os2;
        os1 << *restrictorFunc;
        os2 << *queryData.expectedRestrictor;

        BOOST_CHECK_EQUAL(os1.str(), os2.str());
    } else {
        BOOST_CHECK_EQUAL(nullptr, context->areaRestrictors);
    }
    BOOST_CHECK_EQUAL(nullptr, context->secIdxRestrictors);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, queryData.expectedStmt);
}

static const std::vector<std::string> UNSAFE_SCISQL_RESTRICTOR_TEST_CASE_DATA = {
        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(ra_Test, decl_Test + 5.0, 1.8, 0.0, 0.05) = 1",

        // The position is a pair of real columns, but not the ones the table is partitioned on.
        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(ra_SG, decl_SG, 1.8, 0.0, 0.05) = 1",

        // Only the latitude column is not a partitioning column.
        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(ra_Test, decl_SG, 1.8, 0.0, 0.05) = 1",

        // The partitioning columns, but passed in the wrong order (lat where lon is expected).
        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(decl_Test, ra_Test, 1.8, 0.0, 0.05) = 1",

        // The position is a constant rather than a column.
        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(1.8, 0.0, 1.8, 0.0, 0.05) = 1",

        // The longitude and latitude come from two different tables.
        "SELECT * FROM LSST.Object o, LSST.Source s "
        "WHERE scisql_s2PtInCircle(o.ra_Test, s.declObjectTest, 1.8, 0.0, 0.05) = 1 "
        "AND o.objectIdObjTest = s.objectIdSourceTest",

        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCircle(ra_SG + 5.0, decl_SG, 6.8, -5.0, 0.05) = 1",

        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInBox(ra_Test + 5.0, decl_Test, 6.82, -5.04, 6.87, -4.99) = 1",

        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInEllipse("
        "ra_Test + 5.0, decl_Test, 6.8, -5.0, 180.0, 180.0, 0.0) = 1",

        "SELECT * FROM LSST.Object "
        "WHERE scisql_s2PtInCPoly("
        "ra_Test + 5.0, decl_Test, "
        "6.82, -5.04, 6.87, -5.04, 6.87, -4.99, 6.82, -4.99) = 1",

        // scisql_angSep() is subject to the same partition-column requirement as the
        // scisql_s2PtIn* functions above
        "SELECT * FROM LSST.Object "
        "WHERE scisql_angSep(ra_SG, decl_SG, 1.8, 0.0) < 0.05",

        // Same as above, with the constant center on the left.
        "SELECT * FROM LSST.Object "
        "WHERE scisql_angSep(1.8, 0.0, ra_SG, decl_SG) < 0.05",

        // Only the latitude column is not a partitioning column.
        "SELECT * FROM LSST.Object "
        "WHERE scisql_angSep(ra_Test, decl_SG, 1.8, 0.0) < 0.05",

        // The partitioning columns, but passed in the wrong order (lat where lon is expected).
        "SELECT * FROM LSST.Object "
        "WHERE scisql_angSep(decl_Test, ra_Test, 1.8, 0.0) < 0.05",
};

// A scisql predicate can only be used as an area restrictor when its lat/lon are the table's
// partitioning columns. The scenarios above should be rejected as invalid area restrictors.
BOOST_DATA_TEST_CASE(UnsafeScisqlPositionIsNotAreaRestrictor, UNSAFE_SCISQL_RESTRICTOR_TEST_CASE_DATA, stmt) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test", "ra_SG", "decl_SG"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_REQUIRE(context);
    BOOST_CHECK_EQUAL(nullptr, context->areaRestrictors);
}

BOOST_AUTO_TEST_CASE(ScisqlWrongNumberOfParameters) {
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
                                             {"Source", {"objectIdSourceTest", "ra_Test", "decl_Test"}}}}}));
    std::string stmt =
            "select * from LSST.Object o, Source s "
            "WHERE scisql_s2PtInBox(o.ra_Test, o.decl_Test, 2, 2, 3, 3, 4)=1 "  // too many args to the scisql
                                                                                // func
            "AND o.objectIdObjTest = s.objectIdSourceTest;";
    BOOST_CHECK_THROW(queryAnaHelper.buildQuerySession(qsTest, stmt), std::runtime_error);

    stmt = "select * from LSST.Object o, Source s "
           "WHERE scisql_s2PtInCPoly(ra_Test, decl_Test, 70, 3, 75, 3.5, 70, 4, 70)=1 "  // odd number of args
                                                                                         // to the scisql func
           "AND o.objectIdObjTest = s.objectIdSourceTest;";
    BOOST_CHECK_THROW(queryAnaHelper.buildQuerySession(qsTest, stmt), std::runtime_error);
}

BOOST_AUTO_TEST_CASE(ObjectSourceJoin) {
    std::string stmt =
            "select * from LSST.Object o, Source s WHERE "
            "qserv_areaspec_box(2,2,3,3) AND o.objectIdObjTest = s.objectIdSourceTest;";
    std::string expected =
            "SELECT * "
            "FROM `LSST`.`Object_100` AS `o`,`LSST`.`Source_100` AS `s` "
            "WHERE scisql_s2PtInBox(`o`.`ra_Test`,`o`.`decl_Test`,2,2,3,3)=1 "
            "AND scisql_s2PtInBox(`s`.`raObjectTest`,`s`.`declObjectTest`,2,2,3,3)=1 "
            "AND `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest"}}, {"Source", {"objectIdSourceTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_REQUIRE(context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
    BOOST_REQUIRE(context->areaRestrictors->front());
    auto restrictorFunc = context->areaRestrictors->front();
    BOOST_REQUIRE(restrictorFunc != nullptr);
    BOOST_CHECK_EQUAL(*restrictorFunc, AreaRestrictorBox("2", "2", "3", "3"));
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(ObjectSelfJoin) {
    std::string stmt = "select count(*) from Object as o1, Object as o2;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(!context->areaRestrictors);
    BOOST_CHECK(!context->secIdxRestrictors);
}

BOOST_AUTO_TEST_CASE(ObjectSelfJoinQualified) {
    std::string stmt =
            "select count(*) from LSST.Object as o1, LSST.Object as o2 "
            "WHERE o1.objectIdObjTest = o2.objectIdObjTest and o1.iFlux > 0.4 and o2.gFlux > 0.4;";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `LSST`.`Object_100` AS `o1`,`LSST`.`Object_100` AS `o2` "
            "WHERE `o1`.`objectIdObjTest`=`o2`.`objectIdObjTest` AND `o1`.`iFlux`>0.4 AND `o2`.`gFlux`>0.4";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"iFlux", "gFlux", "objectIdObjTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(ObjectSelfJoinWithAs) {
    // AS alias in column select, <> operator
    std::string stmt =
            "select o1.objectId, o2.objectI2, scisql_angSep(o1.ra_PS,o1.decl_PS,o2.ra_PS,o2.decl_PS) AS "
            "distance "
            "from LSST.Object as o1, LSST.Object as o2 "
            "where o1.foo <> o2.foo and o1.objectIdObjTest = o2.objectIdObjTest;";
    std::string expected =
            "SELECT `o1`.`objectId` AS `o1.objectId`,`o2`.`objectI2` AS `o2.objectI2`,"
            "scisql_angSep(`o1`.`ra_PS`,`o1`.`decl_PS`,`o2`.`ra_PS`,`o2`.`decl_PS`) AS `distance` "
            "FROM `LSST`.`Object_100` AS `o1`,`LSST`.`Object_100` AS `o2` "
            "WHERE `o1`.`foo`<>`o2`.`foo` AND `o1`.`objectIdObjTest`=`o2`.`objectIdObjTest`";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectId", "objectI2", "ra_PS", "decl_PS", "foo", "objectIdObjTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(!context->areaRestrictors);
    BOOST_CHECK(!context->secIdxRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(!context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}
#if 0
BOOST_AUTO_TEST_CASE(ObjectSelfJoinOutBand) {
    std::string stmt = "select count(*) from LSST.Object as o1, LSST.Object as o2;";
    std::string expected ="select count(*) from LSST.%$#Object_sc1%$# as o1,LSST.%$#Object_sc2%$# as o2 WHERE (scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,1,1,1.3) = 1) AND (scisql_s2PtInCircle(o2.ra_Test,o2.decl_Test,1,1,1.3) = 1) AND (scisql_s2PtInBox(o1.ra_Test,o1.decl_Test,5,2,6,3) = 1) AND (scisql_s2PtInBox(o2.ra_Test,o2.decl_Test,5,2,6,3) = 1) UNION select count(*) from LSST.%$#Object_sc1%$# as o1,LSST.%$#Object_sfo%$# as o2 WHERE (scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,1,1,1.3) = 1) AND (scisql_s2PtInCircle(o2.ra_Test,o2.decl_Test,1,1,1.3) = 1) AND (scisql_s2PtInBox(o1.ra_Test,o1.decl_Test,5,2,6,3) = 1) AND (scisql_s2PtInBox(o2.ra_Test,o2.decl_Test,5,2,6,3) = 1);";

    std::map<std::string, std::string> hintedCfg(config);
    hintedCfg["query.hints"] = "circle,1,1,1.3;box,5,2,6,3";
    SqlParseRunner::Ptr spr = getRunner(stmt, hintedCfg);
    testStmt2(spr);
    //std::cout << "Parse result: " << spr->queryAnaHelper.getParseresult() << "\n";
    BOOST_CHECK(spr->getHasChunks());
    BOOST_CHECK(spr->getHasSubChunks());
    BOOST_CHECK(spr->getHasAggregate());
    BOOST_CHECK_EQUAL(spr->queryAnaHelper.getParseresult(), expected);
}
#endif

BOOST_AUTO_TEST_CASE(ObjectSelfJoinDistance) {
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE qserv_areaspec_box(5.5, 5.5, 6.1, 6.1) AND "
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) < 0.02";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o1`,"
            "`Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o2` "
            "WHERE scisql_s2PtInBox(`o1`.`ra_Test`,`o1`.`decl_Test`,5.5,5.5,6.1,6.1)=1 "
            "AND scisql_s2PtInBox(`o2`.`ra_Test`,`o2`.`decl_Test`,5.5,5.5,6.1,6.1)=1 "
            "AND scisql_angSep(`o1`.`ra_Test`,`o1`.`decl_Test`,`o2`.`ra_Test`,`o2`.`decl_Test`)<0.02";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr != context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(ObjectSelfJoinPtInCircle) {
    // A spatial self-join expressed with point-in-circle syntax is equivalent to a scisql_angSep()
    // comparison and should be recognized as a near-neighbor join.
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE qserv_areaspec_box(5.5, 5.5, 6.1, 6.1) AND "
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) = 1";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o1`,"
            "`Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o2` "
            "WHERE scisql_s2PtInBox(`o1`.`ra_Test`,`o1`.`decl_Test`,5.5,5.5,6.1,6.1)=1 "
            "AND scisql_s2PtInBox(`o2`.`ra_Test`,`o2`.`decl_Test`,5.5,5.5,6.1,6.1)=1 "
            "AND scisql_s2PtInCircle(`o1`.`ra_Test`,`o1`.`decl_Test`,"
            "`o2`.`ra_Test`,`o2`.`decl_Test`,0.02)=1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr != context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual2 = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual2, expected);
}

BOOST_AUTO_TEST_CASE(PtInCircleJoinForms) {
    // scisql_s2PtInCircle() call may appear on either side of "=" or "<=>"
    std::vector<std::string> const predicates = {
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) = 1",
            "1 = scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02)",
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) <=> 1",
            "1 <=> scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02)"};
    for (auto const& predicate : predicates) {
        std::string stmt = "select count(*) from LSST.Object o1,LSST.Object o2 WHERE " + predicate;
        qsTest.sqlConfig =
                SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
        BOOST_CHECK_EQUAL(qs->getError(), "");
        std::shared_ptr<QueryContext> context = qs->dbgGetContext();
        BOOST_CHECK(context);
        BOOST_CHECK(context->hasChunks());
        BOOST_CHECK(context->hasSubChunks());
    }
}

BOOST_AUTO_TEST_CASE(PtInCircleJoinUnsupportedOperators) {
    // scisql_s2PtInCircle() only ever returns 0 or 1, so only plain equality against 1 is recognized as a
    // join predicate
    std::vector<std::string> const predicates = {
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) != 0",
            "0 < scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02)"};
    for (auto const& predicate : predicates) {
        std::string stmt = "select count(*) from LSST.Object o1,LSST.Object o2 WHERE " + predicate;
        qsTest.sqlConfig =
                SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
        BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
    }
}

BOOST_AUTO_TEST_CASE(SpatialJoinNonFiniteRadiusRejected) {
    // strtod converts an out-of-range numeric literal to infinity. It must not establish a spatial edge.
    std::vector<std::string> const predicates = {
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) < 1e400",
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,1e400) = 1"};
    for (auto const& predicate : predicates) {
        std::string stmt = "select count(*) from LSST.Object o1,LSST.Object o2 WHERE " + predicate;
        qsTest.sqlConfig =
                SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
        BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
    }
}

BOOST_AUTO_TEST_CASE(PtInCircleAntiJoin) {
    // A point outside the circle selects distant pairs, which cannot be evaluated using partition-local data.
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) = 0";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(NegatedPtInCircleJoinNotMisread) {
    // Similar to PtInCircleAntiJoin, but with NOT.
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE NOT scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) = 1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(PtInCircleJoinWithConeRestrictor) {
    // Join AND a spatial restrictor
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,6,6,0.3) = 1 AND "
            "scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,0.02) = 1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_REQUIRE(context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
    BOOST_REQUIRE(context->areaRestrictors->front());
    BOOST_CHECK_EQUAL(*context->areaRestrictors->front(), AreaRestrictorCircle("6", "6", "0.3"));
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
}

BOOST_AUTO_TEST_CASE(AngSepAsConeRestrictor) {
    // scisql_angSep() with a constant center, bounded above, is equivalent to scisql_s2PtInCircle() = 1
    std::vector<std::string> const predicates = {"scisql_angSep(ra_Test, decl_Test, 1.5, 3) < 0.1",
                                                 "scisql_angSep(ra_Test, decl_Test, 1.5, 3) <= 0.1",
                                                 "0.1 > scisql_angSep(ra_Test, decl_Test, 1.5, 3)",
                                                 "scisql_angSep(1.5, 3, ra_Test, decl_Test) < 0.1",
                                                 "scisql_angSep(ra_Test, decl_Test, 1.5, 3) = 0.1",
                                                 "scisql_angSep(ra_Test, decl_Test, 1.5, 3) <=> 0.1"};
    for (auto const& predicate : predicates) {
        std::string stmt = "select * from Object where " + predicate;
        qsTest.sqlConfig =
                SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
        BOOST_CHECK_EQUAL(qs->getError(), "");
        std::shared_ptr<QueryContext> context = qs->dbgGetContext();
        BOOST_CHECK(context);
        BOOST_REQUIRE(context->areaRestrictors);
        BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
        BOOST_REQUIRE(context->areaRestrictors->front());
        BOOST_CHECK_EQUAL(*context->areaRestrictors->front(), AreaRestrictorCircle("1.5", "3", "0.1"));
        BOOST_CHECK(context->hasChunks());
        BOOST_CHECK(!context->hasSubChunks());
    }
}

BOOST_AUTO_TEST_CASE(AngSepLowerBoundNoRestrictor) {
    // Bounding scisql_angSep() from below selects points outside the cone; no restrictor produced
    std::string stmt = "select * from Object where scisql_angSep(ra_PS, decl_PS, 1.5, 3) > 0.1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
}

BOOST_AUTO_TEST_CASE(NegativeAngSepConeThresholdRejected) {
    // A negative scisql_angSep() threshold can never be satisfied, so should error
    std::string stmt = "select * from Object where scisql_angSep(ra_PS, decl_PS, 1.5, 3) < -0.1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:scisql_angSep() comparison threshold must be a non-negative "
                      "number, got -0.100000");
}

BOOST_AUTO_TEST_CASE(AngSepConeRestrictorWithAngSepJoin) {
    // Cone restrictor AND a spatial join, both via scisql_angSep()
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE scisql_angSep(o1.ra_Test, o1.decl_Test, 6, 6) < 0.3 AND "
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) < 0.02";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_REQUIRE(context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->areaRestrictors->size(), 1U);
    BOOST_REQUIRE(context->areaRestrictors->front());
    BOOST_CHECK_EQUAL(*context->areaRestrictors->front(), AreaRestrictorCircle("6", "6", "0.3"));
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
}

BOOST_AUTO_TEST_CASE(AngSepJoinUnsupportedOperators) {
    // "!= r" and "<> r" match nearly everything regardless of separation, so can't be expressed as a bounded
    // chunk-overlap join.
    std::vector<std::string> const predicates = {
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) != 0.02",
            "scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) <> 0.02"};
    for (auto const& predicate : predicates) {
        std::string stmt = "select count(*) from LSST.Object o1,LSST.Object o2 WHERE " + predicate;
        qsTest.sqlConfig =
                SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
        BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
    }
}

BOOST_AUTO_TEST_CASE(UnrelatedNegativeConstantNotMistakenForAngSep) {
    // A "col < negative constant" predicate unrelated to scisql_angSep() must not be rejected
    std::string stmt = "select * from LSST.Object o1 WHERE o1.mag < -5";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test", "mag"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
}

BOOST_AUTO_TEST_CASE(NegativeAngSepThresholdRejected) {
    // A negative scisql_angSep() threshold can never be satisfied, so it should error
    std::string stmt =
            "select * from LSST.Object o, Source s "
            "WHERE o.objectIdObjTest = s.objectIdSourceTest AND "
            "scisql_angSep(o.ra_Test,o.decl_Test,s.ra_Test,s.decl_Test) < -0.5;";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
                                             {"Source", {"objectIdSourceTest", "ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:scisql_angSep() comparison threshold must be a non-negative "
                      "number, got -0.500000");
}

BOOST_AUTO_TEST_CASE(NegativePtInCircleRadiusRejected) {
    // A negative scisql_s2PtInCircle() radius can never be satisfied, so it should error
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE scisql_s2PtInCircle(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test,-0.5) = 1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:scisql_s2PtInCircle() radius must be a non-negative number, "
                      "got -0.500000");
}

BOOST_AUTO_TEST_CASE(NegativePtInCircleRestrictorRadiusRejected) {
    // Same as NegativePtInCircleRadiusRejected, but for the single-table restrictor form
    std::string stmt =
            "select * from LSST.Object o WHERE scisql_s2PtInCircle(o.ra_Test, o.decl_Test, 1, 1, -0.5) = 1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:scisql_s2PtInCircle() radius must be a non-negative number, "
                      "got -0.500000");
}

BOOST_AUTO_TEST_CASE(NegatedPtInCircleRestrictorNotMisread) {
    // "NOT scisql_s2PtInCircle(...) = 1" describes everything OUTSIDE the circle, which is not a bounded area
    // constraint
    std::string stmt =
            "select * from LSST.Object o "
            "WHERE NOT scisql_s2PtInCircle(o.ra_Test, o.decl_Test, 1, 1, 1.3) = 1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(nullptr == context->areaRestrictors);
}

BOOST_AUTO_TEST_CASE(NegatedAngSepRestrictorNotMisread) {
    // Same as above, for the scisql_angSep() as restrictor
    std::string stmt = "select * from Object where NOT scisql_angSep(ra_PS, decl_PS, 1.5, 3) < 0.1";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(nullptr == context->areaRestrictors);
}

BOOST_AUTO_TEST_CASE(SelfJoinAliased) {
    // o2.ra_PS and o2.ra_PS_Sigma have to be aliased in order to produce
    // a result that can't be stored in a table as-is.
    // It's also a non-distance-bound spatially-unlimited query. Qserv should
    // reject this during query analysis. But the parser should still handle it.
    std::string stmt =
            "select o1.ra_PS, o1.ra_PS_Sigma, o2.ra_PS ra_PS2, o2.ra_PS_Sigma ra_PS_Sigma2 "
            "from Object o1, Object o2 "
            "where o1.ra_PS_Sigma < 4e-7 and o2.ra_PS_Sigma < 4e-7;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "ra_PS_Sigma"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(!context->needsMerge);
}

BOOST_AUTO_TEST_CASE(AliasHandling) {
    std::string stmt =
            "select o1.ra_PS, o1.ra_PS_Sigma, s.dummy, Exposure.exposureTime "
            "from LSST.Object o1,  Source s, Exposure "
            "WHERE o1.objectIdObjTest = s.objectIdSourceTest AND Exposure.id = o1.exposureId;";
    std::string expected =
            "SELECT `o1`.`ra_PS` AS `o1.ra_PS`,`o1`.`ra_PS_Sigma` AS `o1.ra_PS_Sigma`,"
            "`s`.`dummy` AS `s.dummy`,`LSST.Exposure`.`exposureTime` AS `Exposure.exposureTime` "
            "FROM `LSST`.`Object_100` AS `o1`,`LSST`.`Source_100` AS `s`,`LSST`.`Exposure` AS "
            "`LSST.Exposure` "
            "WHERE `o1`.`objectIdObjTest`=`s`.`objectIdSourceTest` AND "
            "`LSST.Exposure`.`id`=`o1`.`exposureId`";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_PS", "ra_PS_Sigma", "objectIdObjTest", "exposureId"}},
               {"Source", {"dummy", "objectIdSourceTest"}},
               {"Exposure", {"exposureTime", "id"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());  // Design question: do subchunks?
    BOOST_CHECK(!context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(SpatialRestr) {
    std::string stmt = "select count(*) from Object where qserv_areaspec_box(359.1, 3.16, 359.2,3.17);";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `LSST`.`Object_100` AS `LSST.Object` "
            "WHERE "
            "scisql_s2PtInBox(`LSST.Object`.`ra_Test`,`LSST.Object`.`decl_Test`,359.1,3.16,359.2,3.17)=1";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr != context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(SpatialRestr2) {  // Redundant?
    std::string stmt = "select count(*) from LSST.Object where qserv_areaspec_box(359.1, 3.16, 359.2,3.17);";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `LSST`.`Object_100` AS `LSST.Object` "
            "WHERE "
            "scisql_s2PtInBox(`LSST.Object`.`ra_Test`,`LSST.Object`.`decl_Test`,359.1,3.16,359.2,3.17)=1";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr != context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(ChunkDensityFail) {
    // Should fail since leading _ is disallowed.
    std::string stmt =
            " SELECT count(*) AS n, AVG(ra_PS), AVG(decl_PS), _chunkId FROM Object GROUP BY _chunkId;";
    char const expectedErr[] =
            "ParseException:Unsupported SQL construct: identifier \"_chunkId\", Identifiers in Qserv "
            "may not start with an underscore.";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS", "_chunkId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr);
    // Remaining session state is undefined after a parse error.
}

BOOST_AUTO_TEST_CASE(ChunkDensity) {
    std::string stmt =
            " SELECT count(*) AS n, AVG(ra_PS), AVG(decl_PS), x_chunkId FROM Object GROUP BY x_chunkId;";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_PS", "decl_PS", "x_chunkId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
}

BOOST_AUTO_TEST_CASE(AltDbName) {
    std::string stmt = "select count(*) from Object where qserv_areaspec_box(359.1, 3.16, 359.2, 3.17);";
    std::string expected =
            "SELECT count(*) AS `QS1_COUNT` FROM "
            "`rplante_PT1_2_u_pt12prod_im3000_qserv`.`Object_100` AS "
            "`rplante_PT1_2_u_pt12prod_im3000_qserv.Object` "
            "WHERE scisql_s2PtInBox(`rplante_PT1_2_u_pt12prod_im3000_qserv.Object`.`ra`,"
            "`rplante_PT1_2_u_pt12prod_im3000_qserv.Object`.`decl`,359.1,3.16,359.2,3.17)=1";
    qsTest.defaultDb = "rplante_PT1_2_u_pt12prod_im3000_qserv";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"rplante_PT1_2_u_pt12prod_im3000_qserv", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), "rplante_PT1_2_u_pt12prod_im3000_qserv");
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr != context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK_EQUAL(actual, expected);
}

// Ticket 2048
BOOST_AUTO_TEST_CASE(NonpartitionedTable) {
    std::string stmt = "SELECT offset, mjdRef, drift FROM LeapSeconds where offset = 10";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"LeapSeconds", {"offset", "mjdRef", "drift"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(!context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(!context->needsMerge);
}

BOOST_AUTO_TEST_CASE(CountQuery) {
    std::string stmt = "SELECT count(*) from Object;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(context->needsMerge);
}

BOOST_AUTO_TEST_CASE(CountQuery2) {
    std::string stmt = "SELECT count(*) from LSST.Source;";
    std::string expected_100 = "SELECT count(*) AS `QS1_COUNT` FROM `LSST`.`Source_100` AS `LSST.Source`";

    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);

    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);

    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto i = qs->cQueryBegin();
    auto e = qs->cQueryEnd();
    BOOST_REQUIRE(i != e);
    auto queryTemplates = qs->makeQueryTemplates();
    auto first = qs->buildChunkQuerySpec(queryTemplates, *i);
    BOOST_CHECK_EQUAL(first->queries->getTemplates().size(), 1U);
    BOOST_CHECK_EQUAL(first->queries->getTemplates()[0], expected_100);
}

BOOST_AUTO_TEST_CASE(SimpleScan) {
    std::string stmt[] = {"SELECT count(*) FROM Object WHERE iFlux < 0.4;",
                          "SELECT rFlux FROM Object WHERE iFlux < 0.4 ;",
                          "SELECT * FROM Object WHERE iRadius_SG between 0.02 AND 0.021 LIMIT 3;"};
    int const num = 3;

    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"iFlux", "rFlux", "iRadius_SG"}}}}}));
    for (int i = 0; i < num; ++i) {
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt[i]);

        std::shared_ptr<QueryContext> context = qs->dbgGetContext();
        BOOST_CHECK(context);
        BOOST_CHECK(context->dominantDbs.size() == 1);
        if (context->dominantDbs.size() == 1) {
            BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
        }
        BOOST_CHECK(nullptr == context->secIdxRestrictors);
        BOOST_CHECK(nullptr == context->areaRestrictors);
        BOOST_CHECK_EQUAL(context->scanInfo->infoTables.size(), 1U);
        if (context->scanInfo->infoTables.size() >= 1) {
            auto p = context->scanInfo->infoTables.front();
            BOOST_CHECK_EQUAL(p.db, "LSST");
            BOOST_CHECK_EQUAL(p.table, "Object");
        }
    }
}

BOOST_AUTO_TEST_CASE(UnpartLimit) {
    std::string stmt = "SELECT * from Science_Ccd_Exposure limit 3;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Science_Ccd_Exposure", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);

    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    // BOOST_CHECK(!spr->getHasChunks());
    // BOOST_CHECK(!spr->getHasSubChunks());
    // BOOST_CHECK(!spr->getHasAggregate());
}

BOOST_AUTO_TEST_CASE(Subquery) {  // ticket #2053
    std::string stmt =
            "SELECT subQueryColumn FROM (SELECT * FROM Object WHERE filterId=4) WHERE rFlux_PS > 0.3;";
    BOOST_CHECK_THROW(HyriseAdapter::makeSelectStmt(stmt), lsst::qserv::ccontrol::ParseException);
    // Expected failure: Subqueries are unsupported.
}

BOOST_AUTO_TEST_CASE(FromParen) {  // Extra paren. Not supported by our grammar.
    std::string stmt = "SELECT * FROM (Object) WHERE rFlux_PS > 0.3;";
    BOOST_CHECK_THROW(HyriseAdapter::makeSelectStmt(stmt), lsst::qserv::ccontrol::ParseException);
}

BOOST_AUTO_TEST_CASE(NewParser) {
    char stmts[][128] = {
            "SELECT table1.* from Science_Ccd_Exposure limit 3;",
            "SELECT * from Science_Ccd_Exposure limit 1;",
            "select ra_PS ra1,decl_PS as dec1 from Object order by dec1;",
            "select o1.iflux_PS o1ps, o2.iFlux_PS o2ps, computeX(o1.one, o2.one) from Object o1, Object o2 "
            "order by o1.objectId;",

            "select ra_PS from LSST.Object where ra_PS between 3 and 4;",
            // Test column ref stuff.
            "select count(*) from LSST.Object_3840, usnob.Object_3840 where LSST.Object_3840.objectId > "
            "usnob.Object_3840.objectId;",
            "select count(*), max(iFlux_PS) from LSST.Object where iFlux_PS > 100 and col1=col2;",
            "select count(*), max(iFlux_PS) from LSST.Object where qserv_areaspec_box(0,0,1,1) and iFlux_PS "
            "> 100 and col1=col2 and col3=4;"};
    for (int i = 0; i < 8; ++i) {
        std::string stmt = stmts[i];
        BOOST_TEST_MESSAGE("----" << stmt << "----");
        BOOST_REQUIRE_NO_THROW(HyriseAdapter::makeSelectStmt(stmt));
    }
}

BOOST_AUTO_TEST_CASE(Mods) {
    char stmts[][128] = {"SELECT ra_PS from Object order by ra_PS limit 3;",
                         "SELECT run, field FROM LSST.Science_Ccd_Exposure order by field limit 2;",
                         "SELECT count(*) from Science_Ccd_Exposure group by visit;",
                         "select count(*) from Object group by flags having count(*) > 3;"};
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_PS", "flags"}}, {"Science_Ccd_Exposure", {"run", "field", "visit"}}}}}));
    for (int i = 0; i < 4; ++i) {
        std::string stmt = stmts[i];
        queryAnaHelper.buildQuerySession(qsTest, stmt);
    }
}

BOOST_AUTO_TEST_CASE(CountNew) {
    std::string stmt =
            "SELECT count(*), sum(Source.flux), flux2, Source.flux3 from Source where "
            "qserv_areaspec_box(0,0,1,1) and flux4=2 and Source.flux5=3;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Source", {"flux", "flux2", "flux3", "flux4", "flux5"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(FluxMag) {
    std::string stmt =
            "SELECT count(*) FROM Object"
            " WHERE  qserv_areaspec_box(1,3,2,4) AND"
            "  scisql_fluxToAbMag(zFlux_PS) BETWEEN 21 AND 21.5;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"zFlux_PS"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(ArithTwoOp) {
    std::string stmt = "SELECT f(one)/f2(two) FROM  Object where qserv_areaspec_box(0,0,1,1);";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"one", "two"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(FancyArith) {
    std::string stmt = "SELECT (1+f(one))/f2(two) FROM  Object where qserv_areaspec_box(0,0,1,1);";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"one", "two"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(Petasky1) {
    // An example slow query from French Petasky colleagues
    std::string stmt =
            "SELECT objectId as id, COUNT(sourceId) AS c"
            " FROM Source GROUP BY objectId HAVING  c > 1000 LIMIT 10;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source", {"objectId", "sourceId"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(Expression) {
    // A query with some expressions
    std::string stmt =
            "SELECT "
            "ROUND(scisql_fluxToAbMag(uFlux_PS)-scisql_fluxToAbMag(gFlux_PS), 0) AS UG, "
            "ROUND(scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS), 0) AS GR "
            "FROM Object "
            "WHERE scisql_fluxToAbMag(gFlux_PS) < 0.2 "
            "AND scisql_fluxToAbMag(uFlux_PS)-scisql_fluxToAbMag(gFlux_PS) >=-0.27 "
            "AND scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS) >=-0.24 "
            "AND scisql_fluxToAbMag(rFlux_PS)-scisql_fluxToAbMag(iFlux_PS) >=-0.27 "
            "AND scisql_fluxToAbMag(iFlux_PS)-scisql_fluxToAbMag(zFlux_PS) >=-0.35 "
            "AND scisql_fluxToAbMag(zFlux_PS)-scisql_fluxToAbMag(yFlux_PS) >=-0.40;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"uFlux_PS", "gFlux_PS", "rFlux_PS", "iFlux_PS", "zFlux_PS", "yFlux_PS"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_CASE(dm646) {
    // non-chunked query
    std::string stmt = "SELECT DISTINCT foo FROM Filter f;";
    std::string expected = "SELECT DISTINCT `f`.`foo` AS `foo` FROM `LSST`.`Filter` AS `f`";
    // FIXME: non-chunked query shouldn't require merge operation, see DM-3165
    std::string expectedMerge = "SELECT DISTINCT `foo` AS `foo` FROM `LSST`.`Filter` AS `f`";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Filter", {"foo"}}, {"Object", {"zNumObs"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
    BOOST_CHECK_EQUAL(queries[1], expectedMerge);

    // chunked query
    stmt = "SELECT DISTINCT zNumObs FROM Object;";
    expected =
            "SELECT DISTINCT `LSST.Object`.`zNumObs` AS `zNumObs` FROM `LSST`.`Object_100` AS `LSST.Object`";
    expectedMerge = "SELECT DISTINCT `zNumObs` AS `zNumObs` FROM `LSST`.`Object` AS `LSST.Object`";
    queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
    BOOST_CHECK_EQUAL(queries[1], expectedMerge);
}

BOOST_AUTO_TEST_CASE(dm681) {
    // Stricter sql_stmt grammer rules: reject trailing garbage
    std::string stmt = "SELECT foo FROM Filter f limit 5";
    std::string stmt2 = "SELECT foo FROM Filter f limit 5;";
    std::string stmt3 = "SELECT foo FROM Filter f limit 5;; ";
    std::string expected = "SELECT `f`.`foo` AS `foo` FROM `LSST`.`Filter` AS `f` LIMIT 5";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Filter", {"foo"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
    queries = queryAnaHelper.getInternalQueries(qsTest, stmt2);
    BOOST_CHECK_EQUAL(queries[0], expected);
    queries = queryAnaHelper.getInternalQueries(qsTest, stmt3);
    BOOST_CHECK_EQUAL(queries[0], expected);

    stmt = "SELECT foo from Filter f limit 5 garbage query !#$%!#$";
    stmt2 = "SELECT foo from Filter f limit 5; garbage query !#$%!#$";
    char const expectedErr[] =
            "ParseException:syntax error, unexpected IDENTIFIER, expecting end of file (line 0, column 33) "
            "in query: \"SELECT foo from Filter f limit 5 garbage query !#$%!#$\"";
    char const expectedErr2[] =
            "ParseException:syntax error, unexpected IDENTIFIER, expecting end of file (line 0, column 34) "
            "in query: \"SELECT foo from Filter f limit 5; garbage query !#$%!#$\"";

    std::shared_ptr<QuerySession> qs;
    qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr);
    qs = queryAnaHelper.buildQuerySession(qsTest, stmt2);
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr2);
}

BOOST_AUTO_TEST_CASE(FuncExprPred) {
    // DM-1784: Nested ValueExpr in function calls.
    std::string stmt =
            "SELECT  o1.objectId "
            "FROM Object o1 "
            "WHERE ABS( (scisql_fluxToAbMag(o1.gFlux_PS)-scisql_fluxToAbMag(o1.rFlux_PS)) - "
            "(scisql_fluxToAbMag(o1.gFlux_PS)-scisql_fluxToAbMag(o1.rFlux_PS)) ) < 1;";
    std::string expected =
            "SELECT `o1`.`objectId` AS `o1.objectId` "
            "FROM `LSST`.`Object_100` AS `o1` "
            "WHERE "
            "ABS((scisql_fluxToAbMag(`o1`.`gFlux_PS`)-scisql_fluxToAbMag(`o1`.`rFlux_PS`))-(scisql_"
            "fluxToAbMag(`o1`.`gFlux_PS`)-scisql_fluxToAbMag(`o1`.`rFlux_PS`)))<1";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectId", "gFlux_PS", "rFlux_PS"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
    stmt = "SELECT  o1.objectId, o2.objectId objectId2 "
           "FROM Object o1, Object o2 "
           "WHERE scisql_angSep(o1.ra_Test, o1.decl_Test, o2.ra_Test, o2.decl_Test) < 0.00001 "
           "AND o1.objectId <> o2.objectId AND "
           "ABS( (scisql_fluxToAbMag(o1.gFlux_PS)-scisql_fluxToAbMag(o1.rFlux_PS)) - "
           "(scisql_fluxToAbMag(o2.gFlux_PS)-scisql_fluxToAbMag(o2.rFlux_PS)) ) < 1;";
    expected =
            "SELECT `o1`.`objectId` AS `o1.objectId`,`o2`.`objectId` AS `objectId2` "
            "FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS "
            "`o1`,`Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o2` "
            "WHERE scisql_angSep(`o1`.`ra_Test`,`o1`.`decl_Test`,`o2`.`ra_Test`,`o2`.`decl_Test`)<"
            "0.00001 "
            "AND `o1`.`objectId`<>`o2`.`objectId` AND "
            "ABS((scisql_fluxToAbMag(`o1`.`gFlux_PS`)-scisql_fluxToAbMag(`o1`.`rFlux_PS`))-(scisql_"
            "fluxToAbMag(`o2`.`gFlux_PS`)-scisql_fluxToAbMag(`o2`.`rFlux_PS`)))<1";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectId", "ra_Test", "decl_Test", "gFlux_PS", "rFlux_PS"}}}}}));
    queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
}

BOOST_AUTO_TEST_SUITE_END()
////////////////////////////////////////////////////////////////////////

BOOST_FIXTURE_TEST_SUITE(Match, QueryAnaFixture)

BOOST_AUTO_TEST_CASE(OrWithFiltering) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"RefObjMatch", {"refObjectId", "objectId", "flags"}}, {"Filter", {"filterId"}}}}}));
    std::vector<std::string> const statements = {
            "SELECT m.objectId FROM RefObjMatch m WHERE m.objectId=1 OR m.refObjectId IS NULL",
            "SELECT m.objectId FROM RefObjMatch m WHERE (m.objectId=1 OR m.refObjectId IS NULL)",
            "SELECT m.objectId FROM Filter f JOIN RefObjMatch m ON f.filterId=1 "
            "WHERE m.objectId=1 OR m.refObjectId IS NULL"};
    for (auto const& stmt : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
            BOOST_REQUIRE(qs->getError().empty());
            auto const parallel = queryAnaHelper.buildFirstParallelQuery(false);
            BOOST_CHECK_NE(parallel.find("WHERE (`m`.`refObjectId` IS NULL OR `m`.`flags`<>2) "
                                         "AND (`m`.`objectId`=1 OR `m`.`refObjectId` IS NULL)"),
                           std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(ReplicatedJoinFiltered) {
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"RefObjMatch", {"refObjectId", "objectId", "flags"}},
                                                       {"Filter", {"filterId", "refObjectId", "flags"}}}}}));
    std::vector<std::string> const statements = {
            "SELECT m.objectId FROM RefObjMatch m JOIN Filter f ON f.filterId=1",
            "SELECT m.objectId FROM Filter f JOIN RefObjMatch m ON f.filterId=1",
            "SELECT m.objectId FROM RefObjMatch m LEFT JOIN Filter f ON f.filterId=1",
            "SELECT m.objectId FROM Filter f RIGHT JOIN RefObjMatch m ON f.filterId=1",
            "SELECT m.objectId FROM RefObjMatch m CROSS JOIN Filter f",
            "SELECT m.objectId FROM RefObjMatch m, Filter f WHERE f.filterId=1",
            "SELECT m.objectId FROM Filter f, Filter g JOIN RefObjMatch m ON g.filterId=1 "
            "WHERE f.filterId=1"};
    for (auto const& stmt : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
            BOOST_REQUIRE(qs->getError().empty());
            auto const parallel = queryAnaHelper.buildFirstParallelQuery(false);
            BOOST_CHECK_NE(parallel.find("(`m`.`refObjectId` IS NULL OR `m`.`flags`<>2)"), std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(PartitionedJoin) {
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"RefObjMatch", {"refObjectId", "objectId"}},
                                                       {"Object", {"objectIdObjTest"}},
                                                       {"Source", {"objectIdSourceTest"}},
                                                       {"Filter", {"filterId"}}}}}));
    std::vector<std::string> const statements = {
            "SELECT m.objectId FROM RefObjMatch m JOIN Object o ON m.objectId=o.objectIdObjTest "
            "JOIN Filter f ON f.filterId=1",
            "SELECT m.objectId FROM Filter f JOIN RefObjMatch m ON f.filterId=1 "
            "JOIN Source s ON m.objectId=s.objectIdSourceTest"};
    for (auto const& stmt : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
            BOOST_REQUIRE(qs->getError().empty());
            auto const parallel = queryAnaHelper.buildFirstParallelQuery(false);
            BOOST_CHECK_EQUAL(parallel.find("`flags`"), std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(RejectReplicatedOuterJoins) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"RefObjMatch", {"objectId"}}, {"Filter", {"filterId"}}}}}));
    std::vector<std::pair<std::string, std::string>> const statements = {
            {"SELECT m.objectId FROM Filter f LEFT JOIN RefObjMatch m ON f.filterId=1",
             "AnalysisError:Query contains a LEFT JOIN between unpartitioned and partitioned tables."},
            {"SELECT m.objectId FROM RefObjMatch m RIGHT JOIN Filter f ON f.filterId=1",
             "AnalysisError:Query contains a RIGHT JOIN between partitioned and unpartitioned tables."}};
    for (auto const& [stmt, expected] : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
            BOOST_CHECK_EQUAL(qs->getError(), expected);
        }
    }
}

BOOST_AUTO_TEST_CASE(MatchTableWithoutWhere) {
    std::string stmt = "SELECT * FROM RefObjMatch;";
    std::string expected =
            "SELECT * FROM `LSST`.`RefObjMatch_100` AS `LSST.RefObjMatch` WHERE "
            "(`LSST.RefObjMatch`.`refObjectId` IS NULL OR `LSST.RefObjMatch`.`flags`<>2)";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"RefObjMatch", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    SelectStmt const& ss = qs->getStmt();
    BOOST_CHECK(context);
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
    BOOST_CHECK(!ss.hasGroupBy());
    BOOST_CHECK(!context->needsMerge);
    std::string actual = queryAnaHelper.buildFirstParallelQuery(false);
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_CASE(MatchTableWithWhere) {
    std::string stmt =
            "SELECT * FROM RefObjMatch WHERE "
            "foo!=bar AND baz<3.14159;";
    std::string expected =
            "SELECT * FROM `LSST`.`RefObjMatch_100` AS `LSST.RefObjMatch` WHERE "
            "(`LSST.RefObjMatch`.`refObjectId` IS NULL OR `LSST.RefObjMatch`.`flags`<>2) "
            "AND `LSST.RefObjMatch`.`foo`<>`LSST.RefObjMatch`.`bar`"
            " AND `LSST.RefObjMatch`.`baz`<3.14159";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"RefObjMatch", {"foo", "bar", "baz"}}}}}));

    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::string actual = queryAnaHelper.buildFirstParallelQuery(false);
    BOOST_CHECK_EQUAL(actual, expected);
}

BOOST_AUTO_TEST_SUITE_END()
////////////////////////////////////////////////////////////////////////
BOOST_FIXTURE_TEST_SUITE(Garbage, QueryAnaFixture)
BOOST_AUTO_TEST_CASE(Garbled) {
    std::string stmt =
            "LECT sce.filterName,sce.field "
            "FROM LSST.Science_Ccd_Exposure AS sce "
            "WHERE sce.field=535 AND sce.camcol LIKE '%' ";
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "ParseException:syntax error, unexpected IDENTIFIER, expecting SELECT or '(' (line 0, "
                      "column 0) in query: \"LECT sce.filterName,sce.field FROM LSST.Science_Ccd_Exposure AS "
                      "sce WHERE sce.field=535 AND sce.camcol LIKE '%' \"");
}

BOOST_AUTO_TEST_SUITE_END()
////////////////////////////////////////////////////////////////////////
BOOST_FIXTURE_TEST_SUITE(EquiJoin, QueryAnaFixture)
BOOST_AUTO_TEST_CASE(FreeIndex) {
    // Equi-join using index and free-form syntax
    std::string stmt =
            "SELECT s.ra, s.decl, o.foo FROM Source s, Object o "
            "WHERE s.objectIdSourceTest=o.objectIdObjTest and o.objectIdObjTest = 430209694171136;";
    std::string expected =
            "SELECT `s`.`ra` AS `s.ra`,`s`.`decl` AS `s.decl`,`o`.`foo` AS `o.foo` "
            "FROM `LSST`.`Source_100` AS `s`,`LSST`.`Object_100` AS `o` "
            "WHERE `s`.`objectIdSourceTest`=`o`.`objectIdObjTest` AND `o`.`objectIdObjTest`=430209694171136";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"foo", "objectIdObjTest"}}, {"Source", {"ra", "decl", "objectIdSourceTest"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
}

BOOST_AUTO_TEST_CASE(SpecIndexUsing) {
    // Equi-join syntax, not supported yet
    std::string stmt =
            "SELECT s.ra, s.decl, o.foo "
            "FROM Object o JOIN Source2 s USING (objectIdObjTest) JOIN Source2 s2 USING (objectIdObjTest) "
            "WHERE o.objectId = 430209694171136;";
    std::string expected =
            "SELECT `s`.`ra` AS `s.ra`,`s`.`decl` AS `s.decl`,`o`.`foo` AS `o.foo` "
            "FROM `LSST`.`Object_100` AS `o` "
            "JOIN `LSST`.`Source2_100` AS `s` USING(`objectIdObjTest`) "
            "JOIN `LSST`.`Source2_100` AS `s2` USING(`objectIdObjTest`) "
            "WHERE `o`.`objectId`=430209694171136";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"foo", "objectId"}}, {"Source2", {"ra", "decl"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
}

BOOST_AUTO_TEST_CASE(SpecIndexOn) {
    std::string stmt =
            "SELECT s.ra, s.decl, o.foo "
            "FROM Object o "
            "JOIN Source s ON s.objectIdSourceTest = Object.objectIdObjTest "
            "JOIN Source s2 ON s.objectIdSourceTest = s2.objectIdSourceTest "
            "WHERE LSST.Object.objectId = 430209694171136;";
    std::string expected =
            "SELECT `s`.`ra` AS `s.ra`,`s`.`decl` AS `s.decl`,`o`.`foo` AS `o.foo` "
            "FROM `LSST`.`Object_100` AS `o` "
            "JOIN `LSST`.`Source_100` AS `s` ON `s`.`objectIdSourceTest`=`o`.`objectIdObjTest` "
            "JOIN `LSST`.`Source_100` AS `s2` ON `s`.`objectIdSourceTest`=`s2`.`objectIdSourceTest` "
            "WHERE `o`.`objectId`=430209694171136";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Object", {"foo", "objectId", "objectIdObjTest"}},
                                                       {"Source", {"ra", "decl", "objectIdSourceTest"}}}}}));
    auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
    BOOST_CHECK_EQUAL(queries[0], expected);
}

BOOST_AUTO_TEST_SUITE_END()

/// table JOIN table syntax
BOOST_FIXTURE_TEST_SUITE(JoinSyntax, QueryAnaFixture)

BOOST_AUTO_TEST_CASE(NegatedEquality) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest"}}, {"Source", {"objectIdSourceTest"}}}}}));
    std::vector<std::string> const statements = {
            "SELECT o.objectIdObjTest FROM Object o, Source s "
            "WHERE NOT (o.objectIdObjTest=s.objectIdSourceTest)",
            "SELECT o.objectIdObjTest FROM Object o JOIN Source s "
            "ON NOT (o.objectIdObjTest=s.objectIdSourceTest)",
            "SELECT o.objectIdObjTest FROM Object o JOIN Source s "
            "ON NOT (NOT (NOT (o.objectIdObjTest=s.objectIdSourceTest)))",
    };
    for (auto const& stmt : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
            BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
        }
    }
}

BOOST_AUTO_TEST_CASE(NegatedEqualityOuterJoin) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest"}}, {"Source", {"objectIdSourceTest"}}}}}));
    for (std::string const joinType : {"LEFT", "RIGHT"}) {
        BOOST_TEST_CONTEXT(joinType) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    "SELECT o.objectIdObjTest FROM Object o " + joinType +
                            " JOIN Source s ON NOT (o.objectIdObjTest=s.objectIdSourceTest)",
                    true);
            BOOST_CHECK_EQUAL(qs->getError(),
                              "AnalysisError:Unable to evaluate query by joining only partition-local data");
        }
    }
}

BOOST_AUTO_TEST_CASE(NegatedEqualityWithLocality) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "foo"}}, {"Source", {"objectIdSourceTest", "foo"}}}}}));
    std::vector<std::string> const statements = {
            "SELECT o.objectIdObjTest FROM Object o, Source s "
            "WHERE o.objectIdObjTest=s.objectIdSourceTest AND NOT (o.foo=s.foo)",
            "SELECT o.objectIdObjTest FROM Object o JOIN Source s "
            "ON o.objectIdObjTest=s.objectIdSourceTest AND NOT (o.foo=s.foo)",
            "SELECT o.objectIdObjTest FROM Object o JOIN Source s "
            "ON NOT (NOT (o.objectIdObjTest=s.objectIdSourceTest)) AND NOT (o.foo=s.foo)",
    };
    for (auto const& stmt : statements) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
            BOOST_REQUIRE(qs->getError().empty());
            auto const parallel = queryAnaHelper.buildFirstParallelQuery(false);
            BOOST_CHECK_NE(parallel.find("NOT"), std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(ImplicitJoin) {
    std::vector<std::pair<std::string, std::string>> const joinForms = {
            {"JOIN", "JOIN"},
            {"INNER JOIN", "JOIN"},
    };
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"foo", "objectIdObjTest"}}, {"Source", {"ra", "decl", "objectIdSourceTest"}}}}}));

    for (auto const& [inputJoin, expectedJoin] : joinForms) {
        BOOST_TEST_CONTEXT("join form: " << inputJoin) {
            std::string const stmt = "SELECT s.ra, s.decl, o.foo FROM Source s " + inputJoin +
                                     " Object o WHERE s.objectIdSourceTest = o.objectIdObjTest "
                                     "AND o.objectIdObjTest = 430209694171136;";
            std::string const expected =
                    "SELECT `s`.`ra` AS `s.ra`,`s`.`decl` AS `s.decl`,`o`.`foo` AS `o.foo` "
                    "FROM `LSST`.`Source_100` AS `s` " +
                    expectedJoin +
                    " `LSST`.`Object_100` AS `o` "
                    "WHERE `s`.`objectIdSourceTest`=`o`.`objectIdObjTest` "
                    "AND `o`.`objectIdObjTest`=430209694171136";

            auto queries = queryAnaHelper.getInternalQueries(qsTest, stmt);
            BOOST_REQUIRE_EQUAL(queries.size(), 3);
            BOOST_CHECK_EQUAL(queries[0], expected);
            BOOST_CHECK(queries[1].empty());
            BOOST_CHECK(queries[2].empty());
        }
    }
}

BOOST_AUTO_TEST_CASE(NaturalJoinRejected) {
    // Verify that the parser rejection is reported through QuerySession before query analysis.
    auto qs =
            queryAnaHelper.buildQuerySession(qsTest, "SELECT o.objectId FROM Object o NATURAL JOIN Source s");
    BOOST_CHECK_EQUAL(qs->getError(),
                      "ParseException:Unsupported SQL construct: NATURAL JOIN; use USING or ON");
}

BOOST_AUTO_TEST_CASE(Cross) {
    std::string stmt =
            "SELECT * "
            "FROM Source s1 CROSS JOIN Source s2 "
            "WHERE s1.bar = s2.bar;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source", {"bar"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(CrossWithOn) {
    std::string stmt = "SELECT * FROM Source s1 CROSS JOIN Source s2 ON s1.bar = s2.bar;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source", {"bar"}}}}}));
    BOOST_CHECK_THROW(queryAnaHelper.buildQuerySession(qsTest, stmt), std::runtime_error);
}

BOOST_AUTO_TEST_CASE(Using) {
    // Equi-join syntax, non-partitioned
    std::string stmt =
            "SELECT * "
            "FROM Filter f JOIN Science_Ccd_Exposure USING(exposureId);";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Filter", {}}, {"Science_Ccd_Exposure", {}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
}

BOOST_AUTO_TEST_SUITE_END()

////////////////////////////////////////////////////////////////////////
// Case01
////////////////////////////////////////////////////////////////////////

BOOST_FIXTURE_TEST_SUITE(Case01Parse, QueryAnaFixture)

BOOST_AUTO_TEST_CASE(Case01_0002) {
    std::string stmt = "SELECT * FROM Object WHERE objectIdObjTest = 430213989000;";
    // std::string expected = "SELECT * FROM LSST.%$#Object%$# WHERE objectId=430213989000;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectIdObjTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr != context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    BOOST_CHECK_EQUAL(context->secIdxRestrictors->size(), 1U);
    BOOST_REQUIRE(context->secIdxRestrictors->front());
    auto compRestr = std::dynamic_pointer_cast<SecIdxCompRestrictor>(context->secIdxRestrictors->front());
    BOOST_REQUIRE(compRestr != nullptr);
    auto secondaryIndexColumn = compRestr->getSecIdxColumnRef();
    BOOST_REQUIRE(secondaryIndexColumn != nullptr);
    BOOST_CHECK_EQUAL(*secondaryIndexColumn, ColumnRef("LSST", "Object", "objectIdObjTest"));
    auto compPredicate = compRestr->getCompPredicate();
    BOOST_REQUIRE(compPredicate != nullptr);
    // the secondaryIndexColumn should have from from the left side of the comparison, check the const value
    // of the right side:
    BOOST_CHECK_EQUAL(compPredicate->right->getConstVal(), "430213989000");
}

BOOST_AUTO_TEST_CASE(Case01_0003) {
    std::string stmt =
            "SELECT s.ra, s.decl, o.raRange, o.declRange "
            "FROM   Object o "
            "JOIN   Source2 s USING (objectIdObjTest) "
            "WHERE  o.objectIdObjTest = 390034570102582 "
            "AND    o.latestObsTime = s.taiMidPoint;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"raRange", "declRange", "objectIdObjTest", "latestObsTime"}},
               {"Source2", {"ra", "decl", "taiMidPoint"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(!context->hasSubChunks());
}

BOOST_AUTO_TEST_CASE(Case01_0012) {
    // This is ticket #2048, actually a proxy problem.
    // Missing paren "(" after WHERE was what the parser received.
    std::string stmt =
            "SELECT sce.filterId, sce.filterName "
            "FROM Science_Ccd_Exposure AS sce "
            "WHERE (sce.visit = 887404831) "
            "AND (sce.raftName = '3,3') "
            "AND (sce.ccdName LIKE '%')";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Science_Ccd_Exposure", {"filterId", "filterName", "visit", "raftName", "ccdName"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    // BOOST_CHECK(!spr->getHasChunks());
    // BOOST_CHECK(!spr->getHasSubChunks());
    // BOOST_CHECK(!spr->getHasAggregate());
    // BOOST_CHECK(spr->getError() == "");
    // should parse okay as a full-scan of sce, non-partitioned.
    // Optional parens may be confusing the parser.
}

BOOST_AUTO_TEST_CASE(Case01_1012) {
    // This is unsupported by the SQL92 grammar, which rejects
    // expressions in ORDER BY because it follows SQL92. Consider
    // patching the grammar to support this.
    std::string stmt =
            "SELECT objectId, iE1_SG, ABS(iE1_SG) FROM Object WHERE iE1_SG between -0.1 and 0.1 ORDER BY "
            "ABS(iE1_SG);";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectId", "iE1_SG"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    char const* expectedErr =
            "ParseException:Unsupported SQL construct: functions in ORDER BY. Select "
            "the expression under "
            "an alias and order by the alias instead, e.g. \"SELECT ..., f(x) AS fx ... ORDER BY fx\".";
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr);
}

BOOST_AUTO_TEST_CASE(Case01_1013) {
    // This is unsupported in SQL92, so the parser rejects
    // expressions in ORDER BY because it uses a SQL92 grammar. Consider
    // patching the grammar to support this.
    std::string stmt =
            "SELECT objectId, ROUND(iE1_SG, 3), ROUND(ABS(iE1_SG), 3) FROM Object WHERE iE1_SG between -0.1 "
            "and 0.1 ORDER BY ROUND(ABS(iE1_SG), 3);";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectId", "iE1_SG"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    char const* expectedErr =
            "ParseException:Unsupported SQL construct: functions in ORDER BY. Select "
            "the expression under "
            "an alias and order by the alias instead, e.g. \"SELECT ..., f(x) AS fx ... ORDER BY fx\".";
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr);
}

// ASC and maybe USING(...) syntax not supported currently.
// Bug applying spatial restrictor to Filter (non-partitioned) is #2052
BOOST_AUTO_TEST_CASE(Case01_1030) {
    std::string stmt =
            "SELECT objectId, taiMidPoint, scisql_fluxToAbMag(psfFlux) "
            "FROM   Source "
            "JOIN   Object USING(objectId) JOIN   Filter USING(filterId) "
            "WHERE qserv_areaspec_box(355, 0, 360, 20) AND filterName = 'g' "
            "ORDER BY objectId, taiMidPoint ASC;";
    // Besides the bugs mentioned above, this query is also not evaluable
    // because the Source and Object director column name is not objectId...
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectId"}},
                                             {"Source", {"objectId", "filterId", "taiMidPoint", "psfFlux"}},
                                             {"Filter", {"filterId", "filterName"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
#if 0  // FIXME
    BOOST_CHECK(spr->getHasChunks());
    BOOST_CHECK(!spr->getHasSubChunks());
    // Aggregation for qserv means a different chunk query
    // and some form of post-fixup query.
    BOOST_CHECK(spr->getHasAggregate());
    BOOST_CHECK_EQUAL(spr->queryAnaHelper.getParseresult(), expected);
#endif
    // std::cout << "Parse output:" << spr->queryAnaHelper.getParseresult() << "\n";
    // But should have a queryAnaHelper.check for ordering-type fixups.
    // "JOIN" syntax, "ORDER BY" with "ASC"
}

BOOST_AUTO_TEST_CASE(Case01_1052) {
    std::string stmt = "SELECT DISTINCT rFlux_PS FROM Object;";
    std::string expected = "SELECT DISTINCT rFlux_PS FROM LSST.%$#Object%$#;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"rFlux_PS"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
#if 0  // FIXME
    SqlParseRunner::Ptr spr = getRunner(stmt);
    testStmt2(spr);
    BOOST_CHECK(spr->getHasChunks());
    BOOST_CHECK(!spr->getHasSubChunks());
    BOOST_CHECK(spr->getHasAggregate());
    BOOST_CHECK_EQUAL(spr->queryAnaHelper.getParseresult(), expected);
#endif
    // FIXME: this is a different kind of aggregation syntax than
    // sum() or count(). Maybe another queryAnaHelper.check separate from
    // HasAggregate().

    // DISTINCT syntax (simplified from 1052)
    // not currently supported? (parser or aggregator)
}

BOOST_AUTO_TEST_CASE(Case01_1081) {
    // This test checks the sub-chunk plan for a ref-match equi-join, so we explicitly disable the
    // optimization here. See testQueryAnaMatchEquiJoin for the optimized case.
    forceMatchEquiJoinRewrite(false);
    // The original statement uses "LEFT JOIN SimRefObject"
    // rather than "INNER JOIN SimRefObject", but we currently cannot
    // evaluate left joins involving overlap.
    std::string stmt =
            "SELECT count(*) FROM   Object o "
            "INNER JOIN RefObjMatch o2t ON (o.objectIdObjTest = o2t.objectId) "
            "INNER JOIN SimRefObject t ON (o2t.refObjectId = t.refObjectId) "
            "WHERE  closestToObj = 1 OR closestToObj is NULL;";
    std::string expected_100_subchunk_core =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o` "
            "JOIN"
            " `LSST`.`RefObjMatch_100` AS `o2t`"
            " ON `o`.`objectIdObjTest`=`o2t`.`objectId` "
            "JOIN"
            " `Subchunks_LSST_100`."
            "`SimRefObject_100_%S\007S%` AS `t` ON "
            "`o2t`.`refObjectId`=`t`.`refObjectId` "
            "WHERE `o`.`closestToObj`=1 OR `o`.`closestToObj` IS NULL";
    std::string expected_100_subchunk_overlap =
            "SELECT count(*) AS `QS1_COUNT` "
            "FROM `Subchunks_LSST_100`.`Object_100_%S\007S%` AS `o` "
            "JOIN"
            " `LSST`.`RefObjMatch_100` AS `o2t`"
            " ON `o`.`objectIdObjTest`=`o2t`.`objectId` "
            "JOIN"
            " `Subchunks_LSST_100`."
            "`SimRefObjectFullOverlap_100_%S\007S%` AS `t` ON "
            "`o2t`.`refObjectId`=`t`.`refObjectId` "
            "WHERE `o`.`closestToObj`=1 OR `o`.`closestToObj` IS NULL";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Object", {"objectIdObjTest", "closestToObj"}},
                                                       {"RefObjMatch", {"objectId", "refObjectId"}},
                                                       {"SimRefObject", {"refObjectId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->dominantDbs.size() == 1);
    if (context->dominantDbs.size() == 1) {
        BOOST_CHECK_EQUAL(*(context->dominantDbs.begin()), std::string("LSST"));
    }
    BOOST_CHECK(nullptr == context->secIdxRestrictors);
    BOOST_CHECK(nullptr == context->areaRestrictors);
    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto i = qs->cQueryBegin();
    auto e = qs->cQueryEnd();
    BOOST_REQUIRE(i != e);
    auto queryTemplates = qs->makeQueryTemplates();
    auto first = qs->buildChunkQuerySpec(queryTemplates, *i);
    int numQueries = first->queries->getTemplates().size();
    BOOST_CHECK_EQUAL(numQueries, 2);
    BOOST_REQUIRE(numQueries > 0);
    BOOST_CHECK_EQUAL(first->queries->getTemplates()[0], expected_100_subchunk_core);
    BOOST_REQUIRE(numQueries > 1);
    BOOST_CHECK_EQUAL(first->queries->getTemplates()[1], expected_100_subchunk_overlap);
    // JOIN syntax, "is NULL" syntax
    BOOST_REQUIRE_EQUAL(first->subChunkIds.size(), 3u);
    BOOST_CHECK_EQUAL(first->subChunkIds[0], 100000);
    BOOST_CHECK_EQUAL(first->subChunkIds[1], 100010);
    BOOST_CHECK_EQUAL(first->subChunkIds[2], 100020);
    forceMatchEquiJoinRewrite(std::nullopt);
}

BOOST_AUTO_TEST_CASE(Case01_1083) {
    std::string stmt =
            "select objectId, sro.*, (sro.refObjectId-1)/2%pow(2,10), typeId "
            "from Source s join RefObjMatch rom using (objectId) "
            "join SimRefObject sro using (refObjectId) where isStar =1 limit 10;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Source", {"objectId"}},
                                                       {"RefObjMatch", {"typeId"}},
                                                       {"SimRefObject", {"refObjectId", "isStar"}}}}}));
    auto querySession = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    // I don't actaully know if this is the correct error, but it used to be that this query doesn't parse
    // at all and after adding parser features it *does* parse, and then causes this analysis error. I'm
    // modifying the test to check for this error to at least verify consistent behavior. When we do more
    // qana work perhaps this can be addressed.
    BOOST_REQUIRE_EQUAL(querySession->getError(),
                        "AnalysisError:Query involves partitioned table joins "
                        "that Qserv does not know how to evaluate using only partition-local data");
#if 0  // FIXME
-    SqlParseRunner::Ptr spr = getRunner(stmt);
-    testStmt2(spr);
-    BOOST_CHECK(spr->getHasChunks());
-    BOOST_CHECK(!spr->getHasSubChunks()); // Are RefObjMatch and
-                                          // SimRefObject chunked/subchunked?
-    BOOST_CHECK(!spr->getHasAggregate());
#endif
}

BOOST_AUTO_TEST_CASE(Case01_2001) {
    std::string stmt =
            "SELECT objectId, "
            "scisql_fluxToAbMag(uFlux_PS), scisql_fluxToAbMag(gFlux_PS), "
            "scisql_fluxToAbMag(rFlux_PS), scisql_fluxToAbMag(iFlux_PS), "
            "scisql_fluxToAbMag(zFlux_PS), scisql_fluxToAbMag(yFlux_PS), "
            "ra_PS, decl_PS FROM   Object "
            "WHERE  ( scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS) > 0.7 OR "
            "scisql_fluxToAbMag(gFlux_PS) > 22.3 ) "
            "AND    scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS) > 0.1 "
            "AND    ( scisql_fluxToAbMag(rFlux_PS)-scisql_fluxToAbMag(iFlux_PS) "
            "< (0.08 + 0.42 * (scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS) - 0.96)) "
            " OR scisql_fluxToAbMag(gFlux_PS)-scisql_fluxToAbMag(rFlux_PS) > 1.26 ) "
            "AND    scisql_fluxToAbMag(iFlux_PS)-scisql_fluxToAbMag(zFlux_PS) < 0.8;";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object",
                                              {"objectId", "ra_PS", "decl_PS", "uFlux_PS", "gFlux_PS",
                                               "rFlux_PS", "iFlux_PS", "zFlux_PS", "yFlux_PS"}}}}}));
    queryAnaHelper.buildQuerySession(qsTest, stmt);
#if 0  // FIXME
    SqlParseRunner::Ptr spr = getRunner(stmt);
    testStmt2(spr);
    BOOST_CHECK(spr->getHasChunks());
    BOOST_CHECK(!spr->getHasSubChunks());
    BOOST_CHECK(!spr->getHasAggregate());
    // complex.
#endif
}

BOOST_AUTO_TEST_CASE(Case01_2004) {
    // simplified to test only:
    // 1) aggregation with aliasing in column spec,
    // 2) case statement in column spec
    std::string stmt =
            "SELECT  COUNT(*) AS totalCount, "
            "SUM(CASE WHEN (typeId=3) THEN 1 ELSE 0 END) AS galaxyCount "
            "FROM Object WHERE rFlux_PS > 10;";

    // CASE in column spec is illegal.
    char const* expectedErr = "ParseException:Unsupported SQL construct: CASE expressions";
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), expectedErr);
}

BOOST_AUTO_TEST_CASE(Case01_2006) {
    std::string stmt =
            "SELECT scisql_fluxToAbMag(uFlux_PS) "
            "FROM   Object WHERE  (objectId % 100 ) = 40;";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectId", "uFlux_PS"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
#if 0  // FIXME
    SqlParseRunner::Ptr spr = getRunner(stmt);
    testStmt2(spr);
    BOOST_CHECK(spr->getHasChunks());
    BOOST_CHECK(!spr->getHasSubChunks());
    BOOST_CHECK(!spr->getHasAggregate());
#endif
    // std::cout << "--SAMPLING--" << spr->queryAnaHelper.getParseresult() << "\n";
    // % op in WHERE clause
}

BOOST_AUTO_TEST_CASE(AngSepNotEqualsAlongsideValidEdgeStillFilters) {
    // "!= r" can't establish evaluability on its own (see AngSepJoinUnsupportedOperators), but
    // *CAN* alongside another predicate that does establish a valid join edge
    std::string stmt =
            "select count(*) from LSST.Object o1,LSST.Object o2 "
            "WHERE scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) <= 0.02 "
            "AND scisql_angSep(o1.ra_Test,o1.decl_Test,o2.ra_Test,o2.decl_Test) != 5";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    // Hyrise normalizes "!=" and "<>" to the same rendering ("<>"), regardless of which the user typed;
    BOOST_CHECK(actual.find("<>5") != std::string::npos || actual.find("<> 5") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(NegatedSecondaryKeyPredicateNotUsedAsRestrictor) {
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectIdObjTest", "ra_Test"}}}}}));
    qsTest.css = lsst::qserv::css::CssAccess::createFromData(mapBuffer, /*readOnly=*/false);

    // Equality on a director column *should* produce a restrictor (see opposite cases below).
    {
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(
                qsTest, "SELECT ra_Test FROM LSST.Object WHERE objectIdObjTest = 42");
        BOOST_CHECK_EQUAL(qs->getError(), "");
        BOOST_CHECK(qs->getSecIdxRestrictors() != nullptr);
    }

    // "col NOT IN (...)" is exclusionary rather than selecting specific values; should not restrict.
    {
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(
                qsTest, "SELECT ra_Test FROM LSST.Object WHERE objectIdObjTest NOT IN (1,2,3)");
        BOOST_CHECK_EQUAL(qs->getError(), "");
        BOOST_CHECK(qs->getSecIdxRestrictors() == nullptr);
    }

    // Same as above, but with "NOT (col = ...)"
    {
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(
                qsTest, "SELECT ra_Test FROM LSST.Object WHERE NOT (objectIdObjTest = 42)");
        BOOST_CHECK_EQUAL(qs->getError(), "");
        BOOST_CHECK(qs->getSecIdxRestrictors() == nullptr);
    }

    // "NOT (col IN (...))" negates the whole IN via enclosing factor; also should not restrict.
    {
        std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(
                qsTest, "SELECT ra_Test FROM LSST.Object WHERE NOT (objectIdObjTest IN (1,2,3))");
        BOOST_CHECK_EQUAL(qs->getError(), "");
        BOOST_CHECK(qs->getSecIdxRestrictors() == nullptr);
    }
}

BOOST_AUTO_TEST_CASE(NestedNegationSecondaryIndexRestrictions) {
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectIdObjTest", "ra_Test"}}}}}));
    std::vector<std::pair<std::string, bool>> const predicates = {
            {"NOT (objectIdObjTest NOT IN (1,2))", true},
            {"NOT (NOT (objectIdObjTest=1))", true},
            {"NOT (NOT (NOT (objectIdObjTest=1)))", false},
            {"NOT (objectIdObjTest IS NOT NULL)", false},
            {"NOT (NOT (objectIdObjTest=1 OR objectIdObjTest=2))", false}};
    for (auto const& [predicate, shouldRestrict] : predicates) {
        BOOST_TEST_CONTEXT(predicate) {
            auto qs =
                    queryAnaHelper.buildQuerySession(qsTest, "SELECT ra_Test FROM Object WHERE " + predicate);
            BOOST_REQUIRE(qs->getError().empty());
            auto const restrictors = qs->getSecIdxRestrictors();
            BOOST_CHECK_EQUAL(restrictors && !restrictors->empty(), shouldRestrict);
        }
    }
}

// Force the match table equi-join chunk rewrite optimization off for these tests
struct NoMatchEquiJoinRewrite {
    NoMatchEquiJoinRewrite() { lsst::qserv::qana::forceMatchEquiJoinRewrite(false); }
    ~NoMatchEquiJoinRewrite() { lsst::qserv::qana::forceMatchEquiJoinRewrite(std::nullopt); }
};

// Ref-match join with an index lookup on the director that isn't the initial vertex.
BOOST_AUTO_TEST_CASE(SecondaryIndexMatchCoreTable) {
    NoMatchEquiJoinRewrite const noRewrite;
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Object", {"objectIdObjTest"}},
                                                       {"SimRefObject", {"refObjectId"}},
                                                       {"RefObjMatch", {"objectId", "refObjectId"}},
                                                       {"RefSource", {"refObjectIdSourceTest"}}}}}));
    std::vector<std::string> const joins = {
            "Object o JOIN RefObjMatch m ON o.objectIdObjTest=m.objectId "
            "JOIN SimRefObject r ON m.refObjectId=r.refObjectId",
            "SimRefObject r JOIN RefObjMatch m ON r.refObjectId=m.refObjectId "
            "JOIN Object o ON m.objectId=o.objectIdObjTest"};
    for (auto const& join : joins) {
        for (auto const& predicate : {"r.refObjectId=1", "r.refObjectId IN (1)", "1=r.refObjectId",
                                      "r.refObjectId=1 AND o.objectIdObjTest=2", "c.refObjectIdSourceTest=1",
                                      "o.objectIdObjTest=2", "o.objectIdObjTest IN (2)"}) {
            BOOST_TEST_CONTEXT(join << " WHERE " << predicate) {
                bool const child = std::string(predicate).find("c.") == 0;
                bool const objectIsCore = std::string(predicate).find("o.") == 0;
                auto qs = queryAnaHelper.buildQuerySession(
                        qsTest,
                        "SELECT o.objectIdObjTest, r.refObjectId FROM " + join +
                                (child ? " JOIN RefSource c ON c.refObjectIdSourceTest=r.refObjectId" : "") +
                                " WHERE " + predicate);
                auto const& restrictors = qs->getDispatchSecIdx();
                BOOST_REQUIRE_EQUAL(restrictors.size(), 1U);
                BOOST_CHECK_EQUAL(restrictors.front().dilationDeg, 0.0);
                BOOST_CHECK_EQUAL(restrictors.front().restrictor->getSecIdxColumnRef()->getTable(),
                                  objectIsCore ? "Object" : "SimRefObject");
                BOOST_CHECK_EQUAL(restrictors.front().restrictor->getSourceColumnRef()->getTableAlias(),
                                  child ? "c" : (objectIsCore ? "o" : "r"));
                qs->addChunk(ChunkSpec::makeFake(100, true));
                auto templates = qs->makeQueryTemplates();
                auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
                auto const& queries = spec->queries->getTemplates();
                BOOST_REQUIRE_EQUAL(queries.size(), 2U);
                BOOST_CHECK(queries[1].find(objectIsCore ? "`SimRefObjectFullOverlap_100_"
                                                         : "`ObjectFullOverlap_100_") != std::string::npos);
                BOOST_CHECK(queries[1].find(objectIsCore ? "`ObjectFullOverlap"
                                                         : "`SimRefObjectFullOverlap") == std::string::npos);
                BOOST_CHECK(queries[1].find("`r`.`refObjectId`") != std::string::npos);
                if (std::string(predicate).find("AND") != std::string::npos) {
                    BOOST_CHECK(queries[1].find("`o`.`objectIdObjTest`=2") != std::string::npos);
                }
            }
        }
    }
}

// Index lookup + area lookup, different director tables
BOOST_AUTO_TEST_CASE(SecondaryIndexAndAreaOnDifferentDirectors) {
    NoMatchEquiJoinRewrite const noRewrite;
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
                                             {"SimRefObject", {"refObjectId"}},
                                             {"RefObjMatch", {"objectId", "refObjectId"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT r.refObjectId FROM Object o "
            "JOIN RefObjMatch m ON o.objectIdObjTest=m.objectId "
            "JOIN SimRefObject r ON m.refObjectId=r.refObjectId "
            "WHERE scisql_s2PtInCircle(o.ra_Test,o.decl_Test,55,-1,0.001)=1 AND r.refObjectId=1");
    auto restrictors = qs->getSecIdxRestrictors();
    BOOST_REQUIRE(restrictors);
    BOOST_REQUIRE_EQUAL(restrictors->size(), 1U);
    auto areas = qs->getAreaRestrictors();
    BOOST_REQUIRE(areas);
    BOOST_REQUIRE_EQUAL(areas->size(), 1U);
    BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
    BOOST_CHECK_GT(qs->getDispatchAreas().front().dilationDeg, 0.0);
    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto templates = qs->makeQueryTemplates();
    auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
    auto const& queries = spec->queries->getTemplates();
    BOOST_REQUIRE_EQUAL(queries.size(), 2U);
    BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_") != std::string::npos);
    BOOST_CHECK(queries[1].find("SimRefObjectFullOverlap_100_") == std::string::npos);
}

// Restrictor columns are case insensitive.
BOOST_AUTO_TEST_CASE(RestrictorColumnCase) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    for (auto const& lookup : {"b.OBJECTIDOBJTEST=1", "b.objectidobjtest IN (1,2)"}) {
        BOOST_TEST_CONTEXT(lookup) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest, std::string("SELECT a.objectIdObjTest FROM Object a, Object b "
                                        "WHERE scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)"
                                        "<0.01 AND ") +
                                    lookup);
            auto restrictors = qs->getSecIdxRestrictors();
            BOOST_REQUIRE(restrictors);
            BOOST_REQUIRE_EQUAL(restrictors->size(), 1U);
            qs->addChunk(ChunkSpec::makeFake(100, true));
            auto templates = qs->makeQueryTemplates();
            auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
            auto const& queries = spec->queries->getTemplates();
            BOOST_REQUIRE_EQUAL(queries.size(), 2U);
            BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_%S\007S%` AS `a`") != std::string::npos);
            BOOST_CHECK(queries[1].find("`Object_100_%S\007S%` AS `b`") != std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(SecondaryIndexChildLocality) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest"}}, {"Source2", {"objectIdObjTest"}}}}}));
    for (auto const& stmt : {"SELECT c.objectIdObjTest FROM Source2 c WHERE c.objectIdObjTest=1",
                             "SELECT c.objectIdObjTest FROM Source2 c JOIN Object o USING(objectIdObjTest) "
                             "WHERE c.objectIdObjTest=1 AND o.objectIdObjTest=1",
                             "SELECT c.objectIdObjTest FROM Source2 c WHERE c.OBJECTIDOBJTEST=1",
                             "SELECT c.objectIdObjTest FROM Source2 c WHERE 1=c.objectidobjtest",
                             "SELECT c.objectIdObjTest FROM Source2 c WHERE c.ObjectIdObjTest IN (1,2)"}) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
            auto restrictors = qs->getSecIdxRestrictors();
            BOOST_REQUIRE(restrictors);
            BOOST_CHECK_EQUAL(restrictors->size(),
                              std::string(stmt).find("JOIN") == std::string::npos ? 1U : 2U);
            auto const& restrictor = *restrictors->front();
            BOOST_CHECK_EQUAL(restrictor.getSecIdxColumnRef()->getTable(), "Object");
            BOOST_CHECK_EQUAL(restrictor.getSecIdxColumnRef()->getColumn(), "objectIdObjTest");
            BOOST_CHECK_EQUAL(restrictor.getSourceColumnRef()->getTableAlias(), "c");
            BOOST_CHECK_EQUAL(restrictor.getSourceColumnRef()->getColumn(), "objectIdObjTest");
        }
    }
}

// The child is the core table, so the director lookup is dilated by the director's overlap.
BOOST_AUTO_TEST_CASE(SecondaryIndexOverlapDilatesDispatch) {
    qsTest.css = lsst::qserv::css::CssAccess::createFromData(mapBuffer);
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nStripes", "50");
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nSubStripes", "4");
    NoMatchEquiJoinRewrite const noRewrite;
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Source2", {"objectIdObjTest", "subChunkId"}},
                                                       {"SimRefObject", {"refObjectId"}},
                                                       {"RefObjMatch", {"objectId", "refObjectId"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT r.refObjectId FROM Source2 c "
            "JOIN RefObjMatch m ON c.objectIdObjTest=m.objectId "
            "JOIN SimRefObject r ON m.refObjectId=r.refObjectId WHERE r.refObjectId=1");
    BOOST_REQUIRE(qs->getError().empty());
    BOOST_REQUIRE(qs->getSecIdxRestrictors());
    BOOST_CHECK_EQUAL(qs->getSecIdxRestrictors()->size(), 1U);
    BOOST_CHECK(qs->getDispatchAreas().empty());
    BOOST_REQUIRE_EQUAL(qs->getDispatchSecIdx().size(), 1U);
    BOOST_CHECK_GT(qs->getDispatchSecIdx().front().dilationDeg, 0.0);
    checkDilatedDispatch(*qs, qs->getDispatchSecIdx().front().dilationDeg);
    BOOST_CHECK(queryAnaHelper.buildFirstParallelQuery().find("`r`.`refObjectId`=1") != std::string::npos);
}

// Spatial self-join with lookups on both sides
BOOST_AUTO_TEST_CASE(SecondaryIndexSpatialSelfJoinCoreTable) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT a.objectIdObjTest, b.objectIdObjTest FROM Object a, Object b "
            "WHERE scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)<0.01 "
            "AND b.objectIdObjTest=1 AND a.objectIdObjTest=2");
    BOOST_REQUIRE(qs->getSecIdxRestrictors());
    BOOST_CHECK_EQUAL(qs->getSecIdxRestrictors()->size(), 2U);
    auto const& restrictors = qs->getDispatchSecIdx();
    BOOST_REQUIRE_EQUAL(restrictors.size(), 1U);
    BOOST_CHECK_EQUAL(restrictors.front().dilationDeg, 0.0);
    BOOST_CHECK_EQUAL(restrictors.front().restrictor->getSourceColumnRef()->getTableAlias(), "b");
    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto templates = qs->makeQueryTemplates();
    auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
    auto const& queries = spec->queries->getTemplates();
    BOOST_REQUIRE_EQUAL(queries.size(), 2U);
    BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_%S\007S%` AS `a`") != std::string::npos);
    BOOST_CHECK(queries[1].find("`Object_100_%S\007S%` AS `b`") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(DirectorChildSpatialJoin) {
    std::string stmt =
            "select count(*) from LSST.Object o, LSST.Source s "
            "WHERE qserv_areaspec_box(5.5, 5.5, 6.1, 6.1) AND "
            "scisql_angSep(o.ra_Test, o.decl_Test, s.raObjectTest, s.declObjectTest) < 0.02";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}},
               {"Source", {"raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK(actual.find("`Subchunks_LSST_100`.`Object_100_") != std::string::npos);
    BOOST_CHECK(actual.find("`LSST`.`Source_100` AS `s`") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(ChildFirstDirectorSecondSpatialJoin) {
    // Same as above but with the child's coordinates written first and the director's second
    std::string stmt =
            "select count(*) from LSST.Object o, LSST.Source s "
            "WHERE qserv_areaspec_box(5.5, 5.5, 6.1, 6.1) AND "
            "scisql_angSep(s.raObjectTest, s.declObjectTest, o.ra_Test, o.decl_Test) < 0.02";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}},
               {"Source", {"raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK(actual.find("`Subchunks_LSST_100`.`Object_100_") != std::string::npos);
    BOOST_CHECK(actual.find("`LSST`.`Source_100` AS `s`") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(ChildAreaNarrowsDispatch) {
    qsTest.css = lsst::qserv::css::CssAccess::createFromData(mapBuffer);
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nStripes", "50");
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nSubStripes", "4");
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    for (bool spatialJoin : {false, true}) {
        BOOST_TEST_CONTEXT("spatial join: " << spatialJoin) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    std::string("SELECT s.objectIdSourceTest FROM Source s") +
                            (spatialJoin ? ", Object o" : "") +
                            " WHERE s.objectIdSourceTest=1 "
                            "AND scisql_s2PtInCircle(s.raObjectTest,s.declObjectTest,10,-83.2,0.01)=1" +
                            (spatialJoin ? " AND scisql_angSep(s.raObjectTest,s.declObjectTest,"
                                           "o.ra_Test,o.decl_Test)<0.01"
                                         : ""));
            BOOST_REQUIRE(qs->getError().empty());
            BOOST_CHECK_EQUAL(qs->dbgGetContext()->hasSubChunks(), spatialJoin);
            BOOST_REQUIRE_EQUAL(qs->getDispatchSecIdx().size(), 1U);
            BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
            BOOST_CHECK_EQUAL(qs->getDispatchAreas().front().dilationDeg, 0.0);
            auto secondaryIndex = std::make_shared<lsst::qserv::qproc::SecondaryIndex>();
            lsst::qserv::qproc::IndexMap indexMap(qs->getDbStriping(), secondaryIndex);
            auto expected = indexMap.getChunks(qs->getDispatchAreas(), qs->getDispatchSecIdx(),
                                               qs->dbgGetContext()->hasSubChunks());
            qs->setupChunking(secondaryIndex);
            auto chunks = qs->getChunksCopy();
            BOOST_CHECK(chunks == expected);
            if (!spatialJoin) {
                auto spec = qs->buildChunkQuerySpec(qs->makeQueryTemplates(), *qs->cQueryBegin());
                BOOST_CHECK(spec->subChunkIds.empty());
            }
        }
    }
}

// For director-child spatial joins, the child must be the core table (no overlap).
// Both the sub-chunk and overlap query must filter the child by subChunkId.
BOOST_AUTO_TEST_CASE(ChildSpatialJoinSubChunkConfinement) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    for (auto const& from : {"Object o, Source s", "Source s, Object o"}) {
        BOOST_TEST_CONTEXT(from) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    std::string("SELECT COUNT(*) FROM ") + from +
                            " WHERE "
                            "scisql_angSep(o.ra_Test,o.decl_Test,s.raObjectTest,s.declObjectTest)<0.02");
            BOOST_REQUIRE(qs->getError().empty());
            qs->addChunk(ChunkSpec::makeFake(100, true));
            auto templates = qs->makeQueryTemplates();
            auto chunk = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
            BOOST_REQUIRE_EQUAL(chunk->queries->getTemplates().size(), 2U);
            for (auto const& sql : chunk->queries->getTemplates()) {
                BOOST_CHECK(sql.find("`s`.`subChunkId`=%S\007S%") != std::string::npos);
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(ChildSpatialJoinMissingSubChunkColumn) {
    // A column belonging to another table does not establish that it exists on the child.
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Object", {"ra_Test", "decl_Test", "subChunkId"}},
                                                       {"Source", {"raObjectTest", "declObjectTest"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT COUNT(*) FROM Object o, Source s "
            "WHERE scisql_angSep(o.ra_Test,o.decl_Test,s.raObjectTest,s.declObjectTest)<0.02",
            true);
    BOOST_CHECK_EQUAL(
            qs->getError(),
            "AnalysisError:Sub-chunked JOINs require a subChunkId column on child table LSST.Source");
}

BOOST_AUTO_TEST_CASE(ChildKeyJoinNeedsNoSubChunkFilter) {
    // A home-subchunk director confines key-joined children even if their stored
    // subChunkId is absent or inconsistent. Neither inner nor outer joins need a filter.
    for (bool hasColumn : {false, true}) {
        std::vector<std::string> childColumns = {"objectIdSourceTest"};
        if (hasColumn) childColumns.push_back("subChunkId");
        qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
                {{"LSST",
                  {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}, {"Source", childColumns}}}}));
        for (auto const& from :
             {"Object a JOIN Source s ON a.objectIdObjTest=s.objectIdSourceTest, Object b",
              "Object a LEFT JOIN Source s ON a.objectIdObjTest=s.objectIdSourceTest, Object b",
              "Source s RIGHT JOIN Object a ON a.objectIdObjTest=s.objectIdSourceTest, Object b",
              "Source s JOIN Object a ON a.objectIdObjTest=s.objectIdSourceTest, Object b"}) {
            BOOST_TEST_CONTEXT(from << ", child has column: " << hasColumn) {
                auto qs = queryAnaHelper.buildQuerySession(
                        qsTest,
                        std::string("SELECT COUNT(*) FROM ") + from +
                                " WHERE scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)<0.02");
                BOOST_REQUIRE(qs->getError().empty());
                auto sql = queryAnaHelper.buildFirstParallelQuery();
                BOOST_CHECK(sql.find("subChunkId") == std::string::npos);
            }
        }
    }
}

// Spatially joined pair on the NULL-extended side of a RIGHT JOIN should be rejected
BOOST_AUTO_TEST_CASE(OuterJoinAroundSpatialPairRejected) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    for (auto const& stmt :
         {"SELECT k.objectIdObjTest FROM Object k JOIN Object i "
          "ON scisql_angSep(k.ra_Test,k.decl_Test,i.ra_Test,i.decl_Test)<0.01 "
          "RIGHT JOIN Object p ON k.objectIdObjTest=p.objectIdObjTest WHERE i.objectIdObjTest=1",
          "SELECT k.objectIdObjTest FROM Object i JOIN Object k "
          "ON scisql_angSep(k.ra_Test,k.decl_Test,i.ra_Test,i.decl_Test)<0.01 "
          "RIGHT JOIN Object p ON k.objectIdObjTest=p.objectIdObjTest"}) {
        BOOST_TEST_CONTEXT(stmt) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
            BOOST_CHECK_EQUAL(qs->getError(), OUTER_SPATIAL_MSG);
        }
    }
}

BOOST_AUTO_TEST_CASE(OuterJoinNotSplitByOverlap) {
    qsTest.css = lsst::qserv::css::CssAccess::createFromData(mapBuffer);
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nStripes", "50");
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nSubStripes", "4");
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    for (auto const& where : {" AND scisql_s2PtInCircle(c.ra_Test,c.decl_Test,55,-1,0.001)=1", ""}) {
        BOOST_TEST_CONTEXT(where) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    std::string("SELECT a.objectIdObjTest, b.objectIdObjTest FROM Object c, Object a "
                                "LEFT JOIN Object b ON a.objectIdObjTest=b.objectIdObjTest "
                                "WHERE scisql_angSep(c.ra_Test,c.decl_Test,a.ra_Test,a.decl_Test)<0.01") +
                            where);
            BOOST_REQUIRE(qs->getError().empty());
            if (*where) {
                auto areas = qs->getAreaRestrictors();
                BOOST_REQUIRE(areas);
                BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
                BOOST_CHECK_GT(qs->getDispatchAreas().front().dilationDeg, 0.0);
            }
            qs->addChunk(ChunkSpec::makeFake(100, true));
            auto templates = qs->makeQueryTemplates();
            auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
            auto const& queries = spec->queries->getTemplates();
            BOOST_REQUIRE_EQUAL(queries.size(), 2U);
            for (auto const& query : queries) {
                BOOST_CHECK(query.find("`Object_100_%S\007S%` AS `a`") != std::string::npos);
                BOOST_CHECK(query.find("`Object_100_%S\007S%` AS `b`") != std::string::npos);
            }
            BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_%S\007S%` AS `c`") != std::string::npos);
        }
    }
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT a.objectIdObjTest, b.objectIdObjTest FROM Object c, Object a "
            "LEFT JOIN Object b ON a.objectIdObjTest=b.objectIdObjTest "
            "WHERE scisql_angSep(c.ra_Test,c.decl_Test,a.ra_Test,a.decl_Test)<0.01 AND c.objectIdObjTest=1");
    BOOST_REQUIRE(qs->getError().empty());
    BOOST_REQUIRE(qs->getSecIdxRestrictors());
    BOOST_CHECK_EQUAL(qs->getSecIdxRestrictors()->size(), 1U);
    BOOST_CHECK(qs->getDispatchAreas().empty());
    checkDilatedDispatch(*qs, 0.01);
    BOOST_CHECK(queryAnaHelper.buildFirstParallelQuery().find("`c`.`objectIdObjTest`=1") !=
                std::string::npos);
}

BOOST_AUTO_TEST_CASE(OuterJoinPreservedSideMayNeedOverlap) {
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
                                             {"Source", {"objectIdSourceTest", "subChunkId"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT a.objectIdObjTest, c.objectIdObjTest FROM Object a JOIN Object c "
            "ON scisql_angSep(a.ra_Test,a.decl_Test,c.ra_Test,c.decl_Test)<0.005 "
            "LEFT JOIN Source b ON a.objectIdObjTest=b.objectIdSourceTest");
    BOOST_REQUIRE(qs->getError().empty());
    qs->addChunk(ChunkSpec::makeFake(100, true));
    auto templates = qs->makeQueryTemplates();
    auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
    auto const& queries = spec->queries->getTemplates();
    BOOST_REQUIRE_EQUAL(queries.size(), 2U);
    for (auto const& query : queries) {
        BOOST_CHECK(query.find("`Object_100_%S\007S%` AS `a`") != std::string::npos);
        // a confines the rows, so the NULL-supplying child gets no sub-chunk filter.
        BOOST_CHECK(query.find("`b`.`subChunkId`") == std::string::npos);
    }
    BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_%S\007S%` AS `c`") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(OuterJoinNullableMatchTable) {
    NoMatchEquiJoinRewrite const noRewrite;
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Object", {"objectIdObjTest"}},
                                                       {"RefObjMatch", {"objectId", "refObjectId"}},
                                                       {"Source", {"objectIdSourceTest"}}}}}));
    auto qs =
            queryAnaHelper.buildQuerySession(qsTest,
                                             "SELECT s.objectIdSourceTest, m.refObjectId FROM RefObjMatch m "
                                             "JOIN Object o ON m.objectId=o.objectIdObjTest "
                                             "RIGHT JOIN Source s ON o.objectIdObjTest=s.objectIdSourceTest");
    BOOST_CHECK_EQUAL(qs->getError(), "");
}

BOOST_AUTO_TEST_CASE(OuterJoinsNeedingOverlapRejected) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    for (std::string const where : {"", " AND b.ra_Test IS NOT NULL AND d.ra_Test IS NOT NULL"}) {
        BOOST_TEST_CONTEXT(where) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    "SELECT a.objectIdObjTest FROM Object a LEFT JOIN Object b ON "
                    "a.objectIdObjTest=b.objectIdObjTest, "
                    "Object c LEFT JOIN Object d ON c.objectIdObjTest=d.objectIdObjTest "
                    "WHERE scisql_angSep(a.ra_Test,a.decl_Test,c.ra_Test,c.decl_Test)<0.01" +
                            where,
                    true);
            BOOST_CHECK_EQUAL(qs->getError(), OUTER_SPATIAL_MSG);
        }
    }
}

BOOST_AUTO_TEST_CASE(ChildCoreTableWithNullableKeyJoinedTable) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    // An optional director does not confine unmatched child rows. An optional
    // second child must not receive a WHERE predicate that rejects its NULL rows.
    for (auto const& from :
         {"Source s LEFT JOIN Object d ON s.objectIdSourceTest=d.objectIdObjTest, Object o",
          "Object d RIGHT JOIN Source s ON s.objectIdSourceTest=d.objectIdObjTest, Object o",
          "Source s LEFT JOIN Source t ON s.objectIdSourceTest=t.objectIdSourceTest, Object o"}) {
        BOOST_TEST_CONTEXT(from) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest,
                    std::string("SELECT COUNT(*) FROM ") + from +
                            " WHERE "
                            "scisql_angSep(o.ra_Test,o.decl_Test,s.raObjectTest,s.declObjectTest)<0.02");
            BOOST_REQUIRE(qs->getError().empty());
            auto sql = queryAnaHelper.buildFirstParallelQuery();
            BOOST_CHECK(sql.find("`s`.`subChunkId`=%S\007S%") != std::string::npos);
            BOOST_CHECK(sql.find("`t`.`subChunkId`") == std::string::npos);
            BOOST_CHECK(sql.find("`d`.`subChunkId`") == std::string::npos);
        }
    }
}

BOOST_AUTO_TEST_CASE(ChildConfinementFiltersFirstChild) {
    // Both children have subChunkId and the key-joined sibling comes first in FROM.
    // Only that first child is filtered.
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest", "subChunkId"}},
               {"Source2", {"objectIdObjTest", "subChunkId"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT COUNT(*) FROM Source2 t JOIN Source s "
            "ON s.objectIdSourceTest=t.objectIdObjTest, Object o "
            "WHERE scisql_angSep(o.ra_Test,o.decl_Test,s.raObjectTest,s.declObjectTest)<0.02");
    BOOST_REQUIRE(qs->getError().empty());
    auto sql = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK(sql.find("`t`.`subChunkId`=%S\007S%") != std::string::npos);
    BOOST_CHECK(sql.find("`s`.`subChunkId`") == std::string::npos);
}

BOOST_AUTO_TEST_CASE(ChildConfinementSkipsChildWithoutSubChunkId) {
    // The first eligible child lacks subChunkId, so confinement must use the later eligible child.
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}},
               {"Source", {"objectIdSourceTest", "raObjectTest", "declObjectTest"}},
               {"Source2", {"objectIdObjTest", "subChunkId"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT COUNT(*) FROM Source s JOIN Source2 t "
            "ON s.objectIdSourceTest=t.objectIdObjTest, Object o "
            "WHERE scisql_angSep(o.ra_Test,o.decl_Test,s.raObjectTest,s.declObjectTest)<0.02",
            true);
    BOOST_REQUIRE(qs->getError().empty());
    auto sql = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK(sql.find("`t`.`subChunkId`=%S\007S%") != std::string::npos);
    BOOST_CHECK(sql.find("`s`.`subChunkId`") == std::string::npos);
}

// Subchunk confinement must only apply to sub-chunk plans
BOOST_AUTO_TEST_CASE(ChildChunkOnlyPlanNeedsNoSubChunkColumn) {
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source", {"objectIdSourceTest"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(qsTest, "SELECT COUNT(*) FROM Source");
    BOOST_REQUIRE(qs->getError().empty());
    BOOST_CHECK(!qs->dbgGetContext()->hasSubChunks());
    BOOST_CHECK(queryAnaHelper.buildFirstParallelQuery().find("subChunkId") == std::string::npos);
}

BOOST_AUTO_TEST_CASE(ChildChildSpatialJoinNotEvaluable) {
    // Reject child joins when overlap cannot be established
    std::string stmt =
            "select count(*) from LSST.Source s, LSST.Source3 s3 "
            "WHERE scisql_angSep(s.raObjectTest, s.declObjectTest, s3.ra3ObjectTest, s3.decl3ObjectTest) < "
            "0.02";
    qsTest.sqlConfig =
            SqlConfig(SqlConfig::MockDbTableColumns({{"LSST",
                                                      {{"Source", {"raObjectTest", "declObjectTest"}},
                                                       {"Source3", {"ra3ObjectTest", "decl3ObjectTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(ChildWithoutSpatialCoordsRejected) {
    // Source2 was not configured in CSS with spatial coordinates. A spatial predicate naming its
    // (non-partitioning) ra/decl columns must not be treated as an admissible join edge.
    std::string stmt =
            "select count(*) from LSST.Object o, LSST.Source2 s2 "
            "WHERE scisql_angSep(o.ra_Test, o.decl_Test, s2.ra, s2.decl) < 0.02";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"ra_Test", "decl_Test"}}, {"Source2", {"ra", "decl"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(ChildNonDistinctColumnsRejected) {
    // Source4 is a child of Object misconfigured in CSS with lonColName equal to its own
    // director column name (dirColName)
    std::string stmt = "select * from LSST.Source4;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source4", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:Child table LSST.Source4 metadata contains non-distinct "
                      "longitude/latitude/director column names");
}

BOOST_AUTO_TEST_CASE(ChildNonDistinctColumnsDifferingOnlyInCaseRejected) {
    // Same as ChildNonDistinctColumnsRejected but the names differ on case only.
    std::string stmt = "select * from LSST.Source6;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Source6", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:Child table LSST.Source6 metadata contains non-distinct "
                      "longitude/latitude/director column names");
}

BOOST_AUTO_TEST_CASE(DirectorNonDistinctColumnsRejected) {
    // Object3 is a director table configured with the same column for lat,lon; should be rejected.
    std::string stmt = "select * from LSST.Object3;";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns({{"LSST", {{"Object3", {}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(),
                      "AnalysisError:Director table LSST.Object3 metadata does not contain non-empty "
                      "and distinct director, longitude and latitude column names.");
}

BOOST_AUTO_TEST_CASE(ChildPartialSpatialColsTreatedAsNoCoords) {
    // Source5 is a child of Object configured with only a longitude column, so reject for spatial join.
    std::string stmt =
            "select count(*) from LSST.Object o, LSST.Source5 s5 "
            "WHERE scisql_angSep(o.ra_Test, o.decl_Test, s5.ra5ObjectTest, s5.someOtherCol) < 0.02";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}}, {"Source5", {"ra5ObjectTest", "someOtherCol"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(MatchTableSpatialPredicateRejected) {
    // Match table has no spatial columns; reject
    std::string stmt =
            "select count(*) from LSST.RefObjMatch m, LSST.Object o "
            "WHERE scisql_angSep(m.refObjectId, m.refObjectId, o.ra_Test, o.decl_Test) < 0.02";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"RefObjMatch", {"refObjectId"}}, {"Object", {"ra_Test", "decl_Test"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

// A child has no overlap, so it is always the initial vertex of a director-child spatial join.
BOOST_AUTO_TEST_CASE(SecondaryIndexOnDirectorOfChildJoin) {
    qsTest.css = lsst::qserv::css::CssAccess::createFromData(mapBuffer);
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nStripes", "50");
    qsTest.css->getKvI()->set("/PARTITIONING/_0000000000/nSubStripes", "4");
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    for (auto const& from : {"LSST.Object o, LSST.Source s", "LSST.Source s, LSST.Object o"}) {
        for (bool const area : {false, true}) {
            BOOST_TEST_CONTEXT(from << (area ? " with area" : "")) {
                auto qs = queryAnaHelper.buildQuerySession(
                        qsTest,
                        std::string("SELECT o.objectIdObjTest FROM ") + from +
                                " WHERE scisql_angSep(o.ra_Test, o.decl_Test, s.raObjectTest, "
                                "s.declObjectTest) < 0.02 AND o.objectIdObjTest = 1" +
                                (area ? " AND scisql_s2PtInCircle(o.ra_Test,o.decl_Test,10,-83.2,5)=1" : ""));
                BOOST_REQUIRE(qs->getError().empty());
                BOOST_REQUIRE(qs->getSecIdxRestrictors());
                BOOST_CHECK_EQUAL(qs->getSecIdxRestrictors()->size(), 1U);
                BOOST_REQUIRE_EQUAL(qs->getDispatchSecIdx().size(), 1U);
                BOOST_CHECK_CLOSE(qs->getDispatchSecIdx().front().dilationDeg, 0.02, 1e-9);
                if (area) {
                    BOOST_REQUIRE(qs->getAreaRestrictors());
                    BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
                    BOOST_CHECK_CLOSE(qs->getDispatchAreas().front().dilationDeg, 0.02, 1e-9);
                    auto secondaryIndex = std::make_shared<lsst::qserv::qproc::SecondaryIndex>();
                    lsst::qserv::qproc::IndexMap indexMap(qs->getDbStriping(), secondaryIndex);
                    auto expected = indexMap.getChunks(qs->getDispatchAreas(), qs->getDispatchSecIdx(),
                                                       qs->dbgGetContext()->hasSubChunks());
                    qs->setupChunking(secondaryIndex);
                    auto const emptyChunks = qs->getEmptyChunks();
                    if (emptyChunks) {
                        expected.erase(std::remove_if(expected.begin(), expected.end(),
                                                      [&](auto const& chunk) {
                                                          return emptyChunks->count(chunk.chunkId) != 0;
                                                      }),
                                       expected.end());
                    }
                    BOOST_CHECK(!qs->getChunksCopy().empty());
                    BOOST_CHECK(qs->getChunksCopy() == expected);
                } else {
                    BOOST_CHECK(qs->getDispatchAreas().empty());
                    checkDilatedDispatch(*qs, 0.02);
                }
                // The lookup still filters rows on the workers.
                BOOST_CHECK(queryAnaHelper.buildFirstParallelQuery().find("`o`.`objectIdObjTest`=1") !=
                            std::string::npos);
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(AreaSpatialSelfJoinCoreTable) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    for (auto const& from : {"Object a, Object b", "Object b, Object a"}) {
        for (auto const& area : {"scisql_s2PtInCircle(b.ra_Test,b.decl_Test,55,-1,0.001)=1",
                                 "scisql_angSep(55,-1,b.ra_Test,b.decl_Test)<0.001"}) {
            BOOST_TEST_CONTEXT(from << " / " << area) {
                auto qs = queryAnaHelper.buildQuerySession(
                        qsTest, std::string("SELECT a.objectIdObjTest, b.objectIdObjTest FROM ") + from +
                                        " WHERE scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)"
                                        "<0.01 AND " +
                                        area);
                auto areas = qs->getAreaRestrictors();
                BOOST_REQUIRE(areas);
                BOOST_REQUIRE_EQUAL(areas->size(), 1U);
                BOOST_REQUIRE_EQUAL(areas->front()->getSourceColumnRefs().size(), 1U);
                BOOST_CHECK_EQUAL(areas->front()->getSourceColumnRefs().front()->getTableAlias(), "b");
                BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
                BOOST_CHECK_EQUAL(qs->getDispatchAreas().front().dilationDeg, 0.0);
                qs->addChunk(ChunkSpec::makeFake(100, true));
                auto templates = qs->makeQueryTemplates();
                auto spec = qs->buildChunkQuerySpec(templates, *qs->cQueryBegin());
                auto const& queries = spec->queries->getTemplates();
                BOOST_REQUIRE_EQUAL(queries.size(), 2U);
                BOOST_CHECK(queries[1].find("`ObjectFullOverlap_100_%S\007S%` AS `a`") != std::string::npos);
                BOOST_CHECK(queries[1].find("`Object_100_%S\007S%` AS `b`") != std::string::npos);
            }
        }
    }
}

// A child has no overlap, so it is the initial vertex of a director-child spatial join. An area
// restrictor on the director is dilated by the join distance
BOOST_AUTO_TEST_CASE(AreaDirectorChildNeighbors) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
               {"Source", {"raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    for (auto const& from : {"LSST.Object o, LSST.Source s", "LSST.Source s, LSST.Object o"}) {
        for (auto const& [area, alias, radius] :
             {std::tuple{"scisql_s2PtInCircle(o.ra_Test,o.decl_Test,55,-1,0.001)=1", "o", 0.02},
              std::tuple{"scisql_s2PtInCircle(s.raObjectTest,s.declObjectTest,55,-1,0.001)=1", "s", 0.0}}) {
            BOOST_TEST_CONTEXT(from << " / " << area) {
                auto qs = queryAnaHelper.buildQuerySession(
                        qsTest, std::string("SELECT o.objectIdObjTest FROM ") + from +
                                        " WHERE scisql_angSep(o.ra_Test, o.decl_Test, s.raObjectTest, "
                                        "s.declObjectTest) < 0.02 AND " +
                                        area);
                auto areas = qs->getAreaRestrictors();
                BOOST_REQUIRE(areas);
                BOOST_REQUIRE_EQUAL(areas->size(), 1U);
                BOOST_CHECK_EQUAL(areas->front()->getSourceColumnRefs().front()->getTableAlias(), alias);
                BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
                BOOST_CHECK_CLOSE(qs->getDispatchAreas().front().dilationDeg + 1.0, radius + 1.0, 1e-9);
            }
        }
    }
}

// qserv_areaspec_* adds a predicate on every chunked reference, including the initial vertex,
// so the region needs no dilation.
BOOST_AUTO_TEST_CASE(AreaspecSpatialSelfJoin) {
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT a.objectIdObjTest, b.objectIdObjTest FROM Object a, Object b "
            "WHERE qserv_areaspec_circle(55,-1,0.001) "
            "AND scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)<0.01");
    auto areas = qs->getAreaRestrictors();
    BOOST_REQUIRE(areas);
    BOOST_REQUIRE_EQUAL(areas->size(), 1U);
    std::set<std::string> aliases;
    for (auto const& source : areas->front()->getSourceColumnRefs()) aliases.insert(source->getTableAlias());
    BOOST_CHECK(aliases == (std::set<std::string>{"a", "b"}));
    BOOST_REQUIRE_EQUAL(qs->getDispatchAreas().size(), 1U);
    BOOST_CHECK_EQUAL(qs->getDispatchAreas().front().dilationDeg, 0.0);
}

BOOST_AUTO_TEST_CASE(SecondaryIndexLocalLookupWins) {
    // Lookups are ANDed. A lookup on the initial vertex already selects every needed partition,
    // so a lookup on a table that needs overlap is not used for chunk selection.
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST", {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}}}}}));
    auto qs = queryAnaHelper.buildQuerySession(
            qsTest,
            "SELECT a.objectIdObjTest FROM Object a, Object b "
            "WHERE scisql_angSep(a.ra_Test,a.decl_Test,b.ra_Test,b.decl_Test)<0.01 "
            "AND scisql_s2PtInCircle(a.ra_Test,a.decl_Test,55,-1,0.001)=1 "
            "AND a.objectIdObjTest=1 AND b.objectIdObjTest=2");
    BOOST_REQUIRE(qs->getSecIdxRestrictors());
    BOOST_CHECK_EQUAL(qs->getSecIdxRestrictors()->size(), 2U);
    auto const& restrictors = qs->getDispatchSecIdx();
    BOOST_REQUIRE_EQUAL(restrictors.size(), 1U);
    BOOST_CHECK_EQUAL(restrictors.front().dilationDeg, 0.0);
    BOOST_CHECK_EQUAL(restrictors.front().restrictor->getSourceColumnRef()->getTableAlias(), "a");
}

BOOST_AUTO_TEST_CASE(DirectorChildPtInCircleSpatialJoin) {
    // The scisql_s2PtInCircle(...) = 1 form of a spatial join, not just scisql_angSep(...) <
    // threshold, must also work between a director and a child with spatial coordinates.
    std::string stmt =
            "select count(*) from LSST.Object o, LSST.Source s "
            "WHERE qserv_areaspec_box(5.5, 5.5, 6.1, 6.1) AND "
            "scisql_s2PtInCircle(o.ra_Test, o.decl_Test, s.raObjectTest, s.declObjectTest, 0.02) = 1";
    qsTest.sqlConfig = SqlConfig(SqlConfig::MockDbTableColumns(
            {{"LSST",
              {{"Object", {"ra_Test", "decl_Test"}},
               {"Source", {"raObjectTest", "declObjectTest", "subChunkId"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt);
    BOOST_CHECK_EQUAL(qs->getError(), "");
    std::shared_ptr<QueryContext> context = qs->dbgGetContext();
    BOOST_CHECK(context);
    BOOST_CHECK(context->hasChunks());
    BOOST_CHECK(context->hasSubChunks());
    std::string actual = queryAnaHelper.buildFirstParallelQuery();
    BOOST_CHECK(actual.find("`Subchunks_LSST_100`.`Object_100_") != std::string::npos);
    BOOST_CHECK(actual.find("`LSST`.`Source_100` AS `s`") != std::string::npos);
}

BOOST_AUTO_TEST_CASE(ChildChildDifferentDirectorsSharedPartitioning) {
    // Source (child of Object) and RefSource (child of SimRefObject) have different director tables but the
    // same partition IDs. This will be allowed in _addSpEdges but rejected later in computeMinimumOverlap
    // since there actually is no overlap.
    std::string stmt =
            "select count(*) from LSST.Source s, LSST.RefSource rs "
            "WHERE scisql_angSep(s.raObjectTest, s.declObjectTest, rs.raRefSourceTest, "
            "rs.declRefSourceTest) < 0.02";
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Source", {"raObjectTest", "declObjectTest"}},
                                             {"RefSource", {"raRefSourceTest", "declRefSourceTest"}}}}}));
    std::shared_ptr<QuerySession> qs = queryAnaHelper.buildQuerySession(qsTest, stmt, true);
    BOOST_CHECK_EQUAL(qs->getError(), NOT_EVALUABLE_MSG);
}

BOOST_AUTO_TEST_CASE(NotRestrictions) {
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST", {{"Object", {"objectIdObjTest", "ra_Test"}}}}}));
    std::vector<std::pair<std::string, bool>> const predicates = {
            {"NOT objectIdObjTest IN (1,2,NULL)", false},
            {"NOT objectIdObjTest BETWEEN 1 AND 2", false},
            {"NOT -objectIdObjTest IN (-1,-2)", false},
            {"NOT objectIdObjTest IN (1,2) OR objectIdObjTest=3", false},
            {"NOT objectIdObjTest NOT IN (1,2)", true},
            {"NOT NOT objectIdObjTest=1", true},
            {"NOT objectIdObjTest IN (1,2) AND objectIdObjTest=3", true}};
    for (auto const& [predicate, shouldRestrict] : predicates) {
        BOOST_TEST_CONTEXT(predicate) {
            auto qs = queryAnaHelper.buildQuerySession(qsTest,
                                                       "SELECT ra_Test FROM Object WHERE " + predicate, true);
            BOOST_CHECK_MESSAGE(qs->getError().empty(), qs->getError());
            if (qs->getError().empty()) {
                auto const restrictors = qs->getSecIdxRestrictors();
                BOOST_CHECK_EQUAL(restrictors && !restrictors->empty(), shouldRestrict);
            }
        }
    }
}

BOOST_AUTO_TEST_SUITE_END()

// SELECT o1.id as o1id,o2.id as o2id,
//        LSST.spdist(o1.ra, o1.decl, o2.ra, o2.decl)
//  AS dist FROM Object AS o1, Object AS o2
//  WHERE ABS(o1.decl-o2.decl) < 0.001
//      AND LSST.spdist(o1.ra, o1.decl, o2.ra, o2.decl) < 0.001
//      AND o1.id != o2.id;

BOOST_FIXTURE_TEST_SUITE(JoinRendering, QueryAnaFixture)

BOOST_AUTO_TEST_CASE(CommaAfterJoin) {
    // ON and USING in comma groups
    qsTest.sqlConfig = SqlConfig(
            SqlConfig::MockDbTableColumns({{"LSST",
                                            {{"Object", {"objectIdObjTest", "ra_Test", "decl_Test"}},
                                             {"Source", {"objectIdSourceTest"}},
                                             {"Filter", {"filterId"}}}}}));
    for (std::string const join : {"JOIN", "LEFT JOIN"}) {
        BOOST_TEST_CONTEXT(join) {
            auto qs = queryAnaHelper.buildQuerySession(
                    qsTest, "SELECT o.objectIdObjTest FROM Object o " + join +
                                    " Source s ON o.objectIdObjTest=s.objectIdSourceTest, "
                                    "Filter JOIN Filter f USING(filterId), Object p "
                                    "WHERE o.objectIdObjTest=p.objectIdObjTest");
            BOOST_REQUIRE(qs->getError().empty());
            BOOST_REQUIRE(qs->getPreFlightStmt() != nullptr);
            for (auto const& [suffix, sql] : std::vector<std::pair<std::string, std::string>>{
                         {"", qs->getPreFlightStmt()->getQueryTemplate().sqlFragment()},
                         {"_100", queryAnaHelper.buildFirstParallelQuery()}}) {
                BOOST_TEST_CONTEXT(sql) {
                    std::string const expected =
                            "`LSST`.`Object" + suffix + "` AS `o` " +
                            (join == "LEFT JOIN" ? "LEFT OUTER JOIN" : "JOIN") + " `LSST`.`Source" + suffix +
                            "` AS `s` ON `o`.`objectIdObjTest`=`s`.`objectIdSourceTest`," +
                            "`LSST`.`Filter` AS `LSST.Filter` JOIN `LSST`.`Filter` AS `f` "
                            "USING(`filterId`)," +
                            "`LSST`.`Object" + suffix + "` AS `p`";
                    auto const from = sql.find(" FROM ");
                    BOOST_REQUIRE(from != std::string::npos);
                    auto const fromClause = sql.substr(from + 6);
                    BOOST_CHECK_EQUAL(fromClause.substr(0, fromClause.find(" WHERE ")), expected);
                }
            }
        }
    }
}

BOOST_AUTO_TEST_SUITE_END()
