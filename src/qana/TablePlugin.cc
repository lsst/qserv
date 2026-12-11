// -*- LSST-C++ -*-
/*
 * LSST Data Management System
 * Copyright 2013-2016 AURA/LSST.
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

/// \file
/// \brief TablePlugin implementation.
///
/// TablePlugin modifies the parsed query to assign an alias to all the table
/// references in the query from-list. It then rewrites all column references
/// (e.g. in the where clause) to use the appropriate aliases. This allows
/// changing a table reference in a query without editing anything except the
/// from-clause.
///
/// During the concrete query planning phase, TablePlugin determines whether
/// each query proposed for parallel (worker-side) execution is actually
/// parallelizable and how this should be done - that is, it determines whether
/// or not sub-chunking should be used and which director table(s) to use
/// overlap for. Finally, it rewrites table references to use name patterns
/// into which (sub-)chunk numbers can be substituted. This act of substitution
/// is the final step in generating the queries sent out to workers.
///
/// \author Daniel L. Wang, SLAC

// Class header
#include "qana/TablePlugin.h"

// System headers
#include <string>

// Third-party headers

// LSST headers
#include "lsst/log/Log.h"

// Qserv headers
#include "css/CssAccess.h"
#include "css/CssError.h"
#include "qana/AnalysisError.h"
#include "qana/QueryMapping.h"
#include "qana/RelationGraph.h"
#include "qana/TableInfoPool.h"
#include "query/FromList.h"
#include "query/FuncExpr.h"
#include "query/GroupByClause.h"
#include "query/HavingClause.h"
#include "query/JoinRef.h"
#include "query/JoinSpec.h"
#include "query/OrderByClause.h"
#include "query/QueryContext.h"
#include "query/SelectList.h"
#include "query/SelectStmt.h"
#include "query/QueryTemplate.h"
#include "query/TableRef.h"
#include "query/typedefs.h"
#include "query/ValueExpr.h"
#include "query/ValueFactor.h"
#include "query/WhereClause.h"
#include "util/common.h"
#include "util/IterableFormatter.h"

namespace {
namespace query = lsst::qserv::query;
using lsst::qserv::qana::AnalysisError;

LOG_LOGGER _log = LOG_GET("lsst.qserv.qana.TablePlugin");

#define MYSQL_FIELD_MAX_LEN 64

void validateOptionalMatch(query::ValueExprPtr const&, query::ValueExprPtr const&) {
    // If the match is optional, we don't need to do anything here.
}

void validateOrderByMatch(query::ValueExprPtr const& valueExpr, query::ValueExprPtr const& valueExprMatch) {
    if (valueExprMatch == nullptr) {
        throw AnalysisError("ORDER BY expressions must match an entry or alias in the SELECT list: \"" +
                            valueExpr->sqlFragment(query::QueryTemplate::NO_ALIAS) + "\"");
    }
}

void validateHavingMatch(query::ValueExprPtr const& valueExpr, query::ValueExprPtr const& valueExprMatch) {
    if (valueExpr->hasAggregation() && valueExprMatch == nullptr) {
        throw AnalysisError(
                "HAVING aggregate expressions must match an entry or alias in the SELECT list: \"" +
                valueExpr->sqlFragment(query::QueryTemplate::NO_ALIAS) + "\"");
    }
}

template <typename CLAUSE_T, typename MatchValidator>
void matchValueExprs(query::QueryContext& context, CLAUSE_T& clause, MatchValidator validateMatch) {
    query::ValueExprPtrRefVector valueExprRefs;
    clause.findValueExprRefs(valueExprRefs);
    for (auto&& valueExprRef : valueExprRefs) {
        auto valueExprMatch = context.getValueExprMatch(valueExprRef.get());
        validateMatch(valueExprRef.get(), valueExprMatch);
        if (valueExprMatch != nullptr) {
            LOGS(_log, LOG_LVL_TRACE,
                 __FUNCTION__ << " replacing valueExpr " << *valueExprRef.get() << " in " << clause
                              << " with " << *valueExprMatch);
            valueExprRef.get() = valueExprMatch;
        }
    }
}

template <typename CLAUSE_T>
void matchValueExprs(query::QueryContext& context, CLAUSE_T& clause) {
    matchValueExprs(context, clause, validateOptionalMatch);
}

void matchTableRefs(lsst::qserv::query::QueryContext& context,
                    std::vector<std::shared_ptr<lsst::qserv::query::ColumnRef>>& columnRefs,
                    bool matchIsRequired) {
    for (auto& columnRef : columnRefs) {
        auto tableRefMatch = context.getTableRefMatch(columnRef);
        if (nullptr == tableRefMatch) {
            if (matchIsRequired) {
                throw AnalysisError("Could not find a table ref match for " + columnRef->sqlFragment());
            }
        } else {
            LOGS(_log, LOG_LVL_TRACE,
                 __FUNCTION__ << " replacing tableRef in " << *columnRef << " with " << *tableRefMatch);
            columnRef->setTable(tableRefMatch);
        }
    }
}

// Change the contents of the ValueExprs to use the TableRef objects that are stored in the context, instead
// of allowing these ValueExprs to own their own unique TableRef objects.
void matchTableRefs(lsst::qserv::query::QueryContext& context,
                    lsst::qserv::query::ValueExprPtrVector& valueExprs, bool matchIsRequired) {
    for (auto&& valueExpr : valueExprs) {
        if (valueExpr->isStar()) {
            auto valueFactor = valueExpr->getFactor();
            auto tableRefMatch = context.getTableRefMatch(valueFactor->getTableStar());
            if (nullptr != tableRefMatch) {
                valueFactor->setStar(tableRefMatch);
            }
        } else {
            // Otherwise, get all the contained column refs and handle them.
            std::vector<std::shared_ptr<lsst::qserv::query::ColumnRef>> columnRefs;
            valueExpr->findColumnRefs(columnRefs);
            matchTableRefs(context, columnRefs, matchIsRequired);
        }
    }
}

template <typename CLAUSE_T>
void matchTableRefs(lsst::qserv::query::QueryContext& context, CLAUSE_T& clause, bool matchIsRequired) {
    lsst::qserv::query::ValueExprPtrVector valueExprs;
    clause.findValueExprs(valueExprs);
    matchTableRefs(context, valueExprs, matchIsRequired);
}

}  // namespace

namespace lsst::qserv::qana {

////////////////////////////////////////////////////////////////////////
// TablePlugin implementation
////////////////////////////////////////////////////////////////////////
void TablePlugin::applyLogical(query::SelectStmt& stmt, query::QueryContext& context) {
    LOGS(_log, LOG_LVL_TRACE, "applyLogical begin:\n\t" << stmt.getQueryTemplate() << "\n\t" << stmt);
    query::FromList& fromList = stmt.getFromList();
    context.collectTopLevelTableSchema(fromList);

    // for each top-level ValueExpr in the SELECT list that does not have an alias, assign an alias that
    // matches the original user query and add that item to the selectListAlias list.
    for (auto& valueExpr : *(stmt.getSelectList().getValueExprList())) {
        if (not valueExpr->hasAlias()) {
            if (not valueExpr->isStar()) {
                auto alias = valueExpr->sqlFragmentNoQuotes(query::QueryTemplate::NO_ALIAS);
                if (alias.size() > MYSQL_FIELD_MAX_LEN) {
                    alias = _getNextValueExprAlias();
                }
                valueExpr->setAlias(alias);
                context.addUsedValueExpr(valueExpr);
            }
        } else {
            valueExpr->setAliasIsUserDefined(true);
            context.addUsedValueExpr(valueExpr);
        }
    }

    query::TableRefList const& fromListTableRefs = fromList.getTableRefList();

    // Add aliases to all table references in the from-list (if they don't exist already) and then patch the
    // other clauses so that they refer to the aliases.
    //
    // The purpose of this is to confine table name references to the from-list so that the later table-name
    // substitution is confined to modifying the from-list.
    //
    // Note also that this must happen after the default db context has been filled in, or alias lookups will
    // be incorrect.

    // make sure the TableRefs in the from list are all completetly populated (db AND table)
    for (auto const& tableRef : fromListTableRefs) {
        tableRef->verifyPopulated(context.defaultDb);
    }

    std::for_each(fromListTableRefs.begin(), fromListTableRefs.end(),
                  [&](query::TableRef::Ptr const& tableRef) { _setAlias(tableRef, context); });

    // Update the dominant db in the plugin and in the context ("dominant" is not the same
    // as the default db).
    // If there is more than one table referenced in the from list, then the dominant db
    // will be the db of the first partitioned table found in the list.
    if (fromListTableRefs.size() > 0) {
        for (auto const& tableRef : fromListTableRefs) {
            // Get the partitioned parameters of the first table referenced in the FROM clause.
            css::PartTableParams const params =
                    context.css->getPartTableParams(tableRef->getDb(), tableRef->getTable());
            if (params.partitioned) {
                _dominantDbs.insert(tableRef->getDb());
            }

            // Process any joins in the from list, and if any of the joined tables are partitioned,
            // add those to the dominant db set as well.
            if (!tableRef->isSimple()) {
                query::JoinRefPtrVector const& joinRefs = tableRef->getJoins();
                for (auto const& joinRef : joinRefs) {
                    auto const& rightTableRef = joinRef->getRight();
                    css::PartTableParams const params = context.css->getPartTableParams(
                            rightTableRef->getDb(), rightTableRef->getTable());
                    if (params.partitioned) {
                        _dominantDbs.insert(rightTableRef->getDb());
                    }
                }
            }
        }
        if (_dominantDbs.empty()) _dominantDbs.insert(fromListTableRefs[0]->getDb());
        context.dominantDbs = _dominantDbs;
    }

    matchTableRefs(context, *stmt.getSelectList().getValueExprList(), true);

    if (stmt.hasOrderBy()) {
        matchTableRefs(context, stmt.getOrderBy(), false);
        matchValueExprs(context, stmt.getOrderBy(), validateOrderByMatch);
    }
    if (stmt.hasWhereClause()) {
        matchTableRefs(context, stmt.getWhereClause(), true);
        matchValueExprs(context, stmt.getWhereClause());
    }
    if (stmt.hasGroupBy()) {
        matchTableRefs(context, stmt.getGroupBy(), false);
        matchValueExprs(context, stmt.getGroupBy());
    }
    if (stmt.hasHaving()) {
        matchTableRefs(context, stmt.getHaving(), false);
        matchValueExprs(context, stmt.getHaving(), validateHavingMatch);
    }

    LOGS(_log, LOG_LVL_TRACE, "OnClauses of Join:");
    // and in the on clauses of all join specifications.
    for (auto const& tableRef : fromListTableRefs) {
        for (auto const& joinRef : tableRef->getJoins()) {
            auto const& joinSpec = joinRef->getSpec();
            if (joinSpec) {
                // A column name in a using clause should be unqualified,
                // so only patch on clauses.
                auto const& onBoolTerm = joinSpec->getOn();
                if (onBoolTerm) {
                    matchTableRefs(context, *onBoolTerm, false);
                    matchValueExprs(context, *onBoolTerm);
                }
            }
        }
    }
    LOGS(_log, LOG_LVL_TRACE, "applyLogical end:\n\t" << stmt.getQueryTemplate() << "\n\t" << stmt);
}

void TablePlugin::applyPhysical(QueryPlugin::Plan& p, query::QueryContext& context) {
    TableInfoPool pool(context.defaultDb, *context.css);
    if (!context.queryMapping) {
        context.queryMapping = std::make_shared<QueryMapping>();
    }

    if ((not p.stmtParallel.empty()) && p.stmtParallel.front() != nullptr) {
        auto stmt = p.stmtParallel.front();
        p.stmtPreFlight = std::make_shared<query::SelectStmt>(stmt->getSelectList().clone(),
                                                              stmt->getFromList().clone());
        LOGS(_log, LOG_LVL_TRACE,
             "set local worker query:" << p.stmtPreFlight->getQueryTemplate().sqlFragment());
    }

    // Process each entry in the parallel select statement set.
    typedef SelectStmtPtrVector::iterator Iter;
    SelectStmtPtrVector newList;
    for (Iter i = p.stmtParallel.begin(), e = p.stmtParallel.end(); i != e; ++i) {
        RelationGraph g(**i, pool, context.secIdxRestrictors, context.areaRestrictors);
        context.dispatchAreas = g.makeDispatchAreas(context.areaRestrictors);
        context.dispatchSecIdxRestrictors = g.makeDispatchSecIdxRestrictors(context.secIdxRestrictors);
        g.rewrite(newList, *context.queryMapping, context);
    }
    p.dominantDbs = _dominantDbs;
    p.stmtParallel.swap(newList);
}

std::string TablePlugin::_getNextValueExprAlias() {
    return "valueExprAlias_" + std::to_string(_nextValueExprAlias++);
}

std::string TablePlugin::_getNextTableRefAlias() {
    return "tableRefAlias_" + std::to_string(_nextTableRefAlias++);
}

void TablePlugin::_setAlias(std::shared_ptr<query::TableRef> const& tableRef, query::QueryContext& context) {
    if (nullptr == tableRef) {
        return;
    }
    if (not tableRef->hasAlias()) {
        std::string alias =
                tableRef->hasDb() ? tableRef->getDb() + "." + tableRef->getTable() : tableRef->getTable();
        if (alias.size() > MYSQL_FIELD_MAX_LEN) {
            alias = _getNextTableRefAlias();
        }
        tableRef->setAlias(alias);
    }
    LOGS(_log, LOG_LVL_TRACE, "adding used table ref:" << *tableRef);
    if (not context.addUsedTableRef(tableRef)) {
        throw std::logic_error("could not set alias for " + tableRef->sqlFragment());
    }
    // If the TableRef being added does have JoinRefs, add those to the list of used TableRefs.
    for (auto&& joinRef : tableRef->getJoins()) {
        _setAlias(joinRef->getRight(), context);
        if (joinRef->getSpec() != nullptr && joinRef->getSpec()->getOn() != nullptr) {
            std::vector<std::shared_ptr<query::ColumnRef>> columnRefs;
            joinRef->getSpec()->getOn()->findColumnRefs(columnRefs);
            matchTableRefs(context, columnRefs, true);
        }
    }
}

}  // namespace lsst::qserv::qana
