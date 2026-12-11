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

/// \file
/// \brief Implementation of parallel query validation/rewriting.

// Class header
#include "qana/RelationGraph.h"

// System headers
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <stdexcept>

// LSST headers
#include "lsst/log/Log.h"

// Qserv headers
#include "qana/MatchEquiJoinRewrite.h"
#include "qana/QueryNotEvaluableError.h"
#include "qana/TableInfoPool.h"

#include "query/AndTerm.h"
#include "query/AreaRestrictor.h"
#include "query/BoolFactor.h"
#include "query/ColumnRef.h"
#include "query/CompPredicate.h"
#include "query/FromList.h"
#include "query/FuncExpr.h"
#include "query/OrTerm.h"
#include "query/QueryContext.h"
#include "query/QueryTemplate.h"
#include "query/SecIdxRestrictor.h"
#include "query/SelectList.h"
#include "query/SelectStmt.h"
#include "query/ValueExpr.h"
#include "query/ValueFactor.h"
#include "query/WhereClause.h"
#include "util/IterableFormatter.h"
#include "global/constants.h"

namespace {
LOG_LOGGER _log = LOG_GET("lsst.qserv.qana.RelationGraph");
}

namespace lsst::qserv::qana {

using query::AndTerm;
using query::BoolFactor;
using query::BoolTerm;
using query::ColumnRef;
using query::CompPredicate;
using query::FuncExpr;
using query::JoinRef;
using query::JoinRefPtrVector;
using query::JoinSpec;
using query::OrTerm;
using query::QueryContext;
using query::QueryTemplate;
using query::SelectStmt;
using query::TableRef;
using query::TableRefList;
using query::ValueExprPtr;
using query::ValueExprPtrVector;
using query::ValueFactor;
using query::ValueFactorPtr;

std::ostream& operator<<(std::ostream& out, Vertex const& vertex) {
    out << "Vertex("
        << "TableRef:" << vertex.tr << ", ";
    if (vertex.info != nullptr) {
        vertex.info->dump(out);
        out << ", ";
    }
    if (vertex.next != nullptr) {
        out << *vertex.next << ", ";
    }
    out << "overlap:" << vertex.overlap;
    out << ")";
    return out;
}

std::ostream& operator<<(std::ostream& out, Edge const& edge) {
    out << "Edge(angSep:" << edge.angSep << ", vertex";
    if (nullptr == edge.vertex) {
        out << "nullptr";
    } else {
        out << *edge.vertex;
    }
    out << ")";
    return out;
}

// ----------------------------------------------------------------
// Vertex implementation

void Vertex::insert(Edge const& e) {
    LOGS(_log, LOG_LVL_TRACE, "Vertex::" << __FUNCTION__ << "(" << this << ")" << e);
    typedef std::vector<Edge>::iterator Iter;
    // Look for an existing edge incident to the same vertex as e using
    // binary search.
    Iter i = std::lower_bound(edges.begin(), edges.end(), e);
    if (i == edges.end() || *i != e) {
        // There isn't one, so insert e into edges, making sure to maintain
        // the sortedness of edges.
        edges.insert(i, e);
    } else {
        // There is one. Keeping both edges around isn't useful for the query
        // validation algorithm, so we look at both e and the existing edge,
        // and retain the one that results in the smallest required overlap
        // increase when traversed by the query validation algorithm.
        bool si = i->isSpatial();
        bool se = e.isSpatial();
        if (si && se) {
            // Both edges are spatial - retain the one with the smaller angular
            // separation threshold.
            i->angSep = std::min(e.angSep, i->angSep);
        } else {
            // Either both edges are non-spatial (and identical), or we
            // have both a spatial constraint and an equality predicate.
            // Spatial edges are only admissible between director tables,
            // and equality predicates between different directors are not
            // admissible. So, a couple sample queries that can lead to this
            // corner case are:
            //
            // SELECT ... FROM Object AS o1 INNER JOIN Object AS o2 ON
            //     scisql_angSep(o1.ra, o1.decl, o2.ra, o2.decl) < 0.1 AND
            //     o1.objectId = o2.objectId;
            //
            // or
            //
            // SELECT ... FROM Object AS o, Source AS s WHERE
            //     o.objectId = s.objectId AND o.objectId = s.objectId;
            i->angSep = std::numeric_limits<double>::quiet_NaN();
        }
    }
}

// ----------------------------------------------------------------
// RelationGraph implementation

namespace {

/// `findFirstNonTrivialChild` returns the first node in `tree` that is not an
/// AndTerm or OrTerm with a single child. The return value can be an AndTerm
/// or OrTerm with multiple children, a BoolFactor, or an UnknownTerm, and may
/// just be the input tree.
BoolTerm::Ptr findFirstNonTrivialChild(BoolTerm::Ptr tree) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    while (true) {
        AndTerm* at = dynamic_cast<AndTerm*>(tree.get());
        OrTerm* ot = dynamic_cast<OrTerm*>(tree.get());
        if (at && at->_terms.size() == 1) {
            tree = at->_terms.front();
        } else if (ot && ot->_terms.size() == 1) {
            tree = ot->_terms.front();
        } else {
            break;
        }
    }
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << *tree);
    return tree;
}

bool isOuterJoin(JoinRef::Type jt) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    return jt == JoinRef::LEFT || jt == JoinRef::RIGHT || jt == JoinRef::FULL;
}

/// `getColumnRef` returns the ColumnRef in `ve` if there is one.
ColumnRef::Ptr getColumnRef(ValueExprPtr const& ve) {
    if (not ve || not ve->isColumnRef()) {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning nullptr");
        return nullptr;
    }
    auto cr = ve->getColumnRef();
    if (nullptr == cr) {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning nullptr");
    } else {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << *cr);
    }
    return cr;
}

// `verifyColumnRef` checks that a column reference has a column name and a table alias, because at this
// stage the ColumnRef's table should have been assigned an alias.
void verifyColumnRef(ColumnRef const& c) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    if (c.getColumn().empty()) {
        throw std::logic_error("Parser/query analysis bug: ColumnRef with an empty column name.");
    }
    if (c.getTableAlias().empty()) {
        throw std::logic_error("Query analysis bug: the column ref " + c.sqlFragment() +
                               " is expected to "
                               "have an aliased table name.");
    }
}

/// `verifyJoin` throws an exception if the given join parameters are invalid
/// or unsupported.
void verifyJoin(JoinRef::Type joinType, bool natural, JoinSpec::Ptr const& joinSpec) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    switch (joinType) {
        case JoinRef::UNION:
            // "table1 UNION JOIN table2" is probably the same thing as
            // "table1 FULL OUTER JOIN table2 ON FALSE". It is deprecated in
            // SQL99 and removed from SQL2003. Bail out because MySQL supports
            // neither union nor full outer joins.
            throw QueryNotEvaluableError("UNION JOIN queries are not currently supported.");
        case JoinRef::FULL:
            // MySQL does not support full outer joins. Though it is possible
            // to rewrite a full outer join as a UNION of a LEFT and RIGHT join
            // (in the absence of aggregation), this is complicated and likely
            // slow, so bail out.
            throw QueryNotEvaluableError("FULL OUTER JOIN queries are not currently supported.");
        case JoinRef::CROSS:
            if (natural || joinSpec) {
                throw std::logic_error(
                        "Parser/query analysis bug: a CROSS JOIN cannot be "
                        "NATURAL or have an ON or USING clause.");
            }
            break;
        case JoinRef::DEFAULT:  // fallthrough
        case JoinRef::INNER:    // fallthrough
        case JoinRef::LEFT:     // fallthrough
        case JoinRef::RIGHT:
            if (natural && joinSpec) {
                throw std::logic_error(
                        "Parser/query analysis bug: a JOIN cannot be NATURAL "
                        "and have an ON or USING clause.");
            }
            break;
        default:
            throw std::logic_error("Parser/query analysis bug: unrecognized join type.");
    }
}

/// `addEqEdge` checks whether an equality predicate involving column `ca`
/// from the table reference in `a` and `cb` from `b` is admissible, and
/// adds corresponding `Edge` objects to each vertex if so. The number of
/// edges added, 0 or 1, is returned.
size_t addEqEdge(std::string const& ca, std::string const& cb, bool outer, Vertex* a, Vertex* b) {
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " columnA:" << ca << ", columnB:" << cb << ", outer:" << outer << ", vertexA:" << a
                      << ", vertexB:" << b);
    if (a == b) {
        // Loops are useless for query analysis.
        return 0;
    }
    TableInfo const& ta = *(a->info);
    TableInfo const& tb = *(b->info);
    LOGS(_log, LOG_LVL_TRACE, "addEqEdge a=" << *a->info << " b=" << *b->info);
    if (ta.isEqPredAdmissible(tb, ca, cb, outer)) {
        // Add a pair of Edge objects, a → b and b → a.
        LOGS(_log, LOG_LVL_TRACE, "addEqEdge true for (" << ca << "," << cb << ")");
        a->insert(Edge(b, std::numeric_limits<double>::quiet_NaN()));
        b->insert(Edge(a, std::numeric_limits<double>::quiet_NaN()));
        return 1;
    }
    LOGS(_log, LOG_LVL_TRACE, "addEqEdge false for (" << ca << "," << cb << ")");
    return 0;
}

/// `getFunc` returns a pointer to the IR node for the call to the function
/// with the given name and parameter count embedded in the given value
/// expression if there is one, and null otherwise.
FuncExpr::Ptr getFunc(ValueExprPtr const& ve, std::string const& name, size_t numParams) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    FuncExpr::Ptr fe;
    if (!ve || ve->getFactorOps().size() != 1) {
        return fe;
    }
    ValueFactorPtr vf = ve->getFactorOps().front().factor;
    if (!vf || vf->getType() != ValueFactor::FUNCTION) {
        return fe;
    }
    fe = vf->getFuncExpr();
    if (!fe || fe->getName() != name || fe->params.size() != numParams) {
        return FuncExpr::Ptr();
    }
    return fe;
}

/// Helper to retrieve a scisql_angSep function from the given value expression
FuncExpr::Ptr getAngSepFunc(ValueExprPtr const& ve) { return getFunc(ve, "scisql_angSep", 4); }

/// Helper to retrieve a scisql_s2PtInCircle function from the given value expression
FuncExpr::Ptr getPtInCircleFunc(ValueExprPtr const& ve) { return getFunc(ve, "scisql_s2PtInCircle", 5); }

/**
 * @brief Get `scisql_angSep` call and numeric threshold in the given comparison predicate.
 *
 * Handles `scisql_angSep(lon1, lat1, lon2, lat2) OP threshold` in either operand order.
 *
 * @param cp The comparison predicate to inspect.
 * @return std::pair<FuncExpr::Ptr, double> Embedded scisql_angSep() and the threshold it
 *         is compared against, or {nullptr, NaN} if inadmissible.
 * @throws QueryNotEvaluableError if the threshold is a numeric constant but is negative.
 */
std::pair<FuncExpr::Ptr, double> getAngSepJoin(CompPredicate const& cp) {
    FuncExpr::Ptr fe;
    double angSep = std::numeric_limits<double>::quiet_NaN();
    switch (cp.op) {
        case query::CompPredicate::LESS_THAN_OP:  // fallthrough
        case query::CompPredicate::LESS_THAN_OR_EQUALS_OP:
            fe = getAngSepFunc(cp.left);
            angSep = cp.right->getNumericConst();
            break;
        case query::CompPredicate::GREATER_THAN_OP:  // fallthrough
        case query::CompPredicate::GREATER_THAN_OR_EQUALS_OP:
            angSep = cp.left->getNumericConst();
            fe = getAngSepFunc(cp.right);
            break;
        case query::CompPredicate::EQUALS_OP:
        case query::CompPredicate::NULL_SAFE_EQUALS_OP:
            fe = getAngSepFunc(cp.left);
            if (!fe) {
                angSep = cp.left->getNumericConst();
                fe = getAngSepFunc(cp.right);
            } else {
                angSep = cp.right->getNumericConst();
            }
            break;
        case query::CompPredicate::NOT_EQUALS_OP:
        case query::CompPredicate::NOT_EQUALS_OP_ALT:
            // We can't satisfy a not-equals join here ('!= r' or '<> r'), which would essentially be querying
            // across almost everything, spanning outside chunk + overlap bounds. Since we can't evaluate this
            // type of join and would provide incorrect results if we tried to, leave 'fe' null.
            break;

            // Intentionally leaving out the default case; we covered all operator types, so if a new one is
            // added later, it will be flagged by -Wswitch to be handled here.
    }

    if (fe && angSep < 0.0) {
        throw QueryNotEvaluableError(
                "scisql_angSep() comparison threshold must be a non-negative "
                "number, got " +
                std::to_string(angSep));
    }
    return {fe, angSep};
}

/**
 * @brief Get `scisql_s2PtInCircle` call and its radius embedded in the given comparison predicate.
 *
 * @param cp The comparison predicate to inspect.
 * @return std::pair<FuncExpr::Ptr, double> Embedded scisql_s2PtInCircle() and its radius or {nullptr, NaN} if
 *         the predicate is not admissible or the radius is not a numeric constant.
 * @throws QueryNotEvaluableError if the radius is a numeric constant but is negative
 */
std::pair<FuncExpr::Ptr, double> getPtInCircleJoin(CompPredicate const& cp) {
    auto const notFound = std::make_pair(FuncExpr::Ptr(), std::numeric_limits<double>::quiet_NaN());
    if (cp.op != query::CompPredicate::EQUALS_OP && cp.op != query::CompPredicate::NULL_SAFE_EQUALS_OP) {
        return notFound;
    }
    FuncExpr::Ptr fe = getPtInCircleFunc(cp.left);
    double comparisonValue = std::numeric_limits<double>::quiet_NaN();
    if (fe) {
        comparisonValue = cp.right->getNumericConst();
    } else {
        fe = getPtInCircleFunc(cp.right);
        if (!fe) {
            return notFound;
        }
        comparisonValue = cp.left->getNumericConst();
    }

    if (comparisonValue != 1.0) {
        // scisql_s2PtInCircle() only returns 0 or 1, and this is only admissible when = 1.
        return notFound;
    }

    double const radius = fe->params.back()->getNumericConst();
    if (radius < 0.0) {
        throw QueryNotEvaluableError("scisql_s2PtInCircle() radius must be a non-negative number, got " +
                                     std::to_string(radius));
    }

    return {fe, radius};
}

/// `getEqColumnRefs` returns the pair of column references in the equality
/// predicate embedded in the given boolean factor. If that is not what
/// the given boolean term corresponds to, a pair of nulls is returned instead.
std::pair<ColumnRef::Ptr, ColumnRef::Ptr> const getEqColumnRefs(BoolTerm::Ptr const& bt) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    std::pair<ColumnRef::Ptr, ColumnRef::Ptr> p;
    // Look for a non-negated BoolFactor containing a single CompPredicate.
    BoolFactor::Ptr bf = std::dynamic_pointer_cast<BoolFactor>(bt);
    if (!bf || bf->_hasNot || bf->_terms.size() != 1) {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << p.first << ", " << p.second);
        return p;
    }
    CompPredicate::Ptr cp = std::dynamic_pointer_cast<CompPredicate>(bf->_terms.front());
    if (!cp || cp->op != query::CompPredicate::EQUALS_OP) {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << p.first << ", " << p.second);
        return p;
    }
    // Extract column references (if they exist)
    ColumnRef::Ptr l = getColumnRef(cp->left);
    ColumnRef::Ptr r = getColumnRef(cp->right);
    if (!l || !r) {
        LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << p.first << ", " << p.second);
        return p;
    }
    verifyColumnRef(*l);
    verifyColumnRef(*r);
    auto ret = std::make_pair(l, r);
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning " << ret.first << ", " << ret.second);
    return ret;
}

}  // anonymous namespace

/// `_addOnEqEdges` adds a graph edge for each admissible top-level equality
/// predicate extracted from the ON clause of the join between table references
/// in this graph and `g`. The number of admissible predicates is returned.
size_t RelationGraph::_addOnEqEdges(BoolTerm::Ptr on, bool outer, RelationGraph& g) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " " << *on << ", outer:" << outer);
    size_t numEdges = 0;
    on = findFirstNonTrivialChild(on);
    AndTerm::Ptr at = std::dynamic_pointer_cast<AndTerm>(on);
    if (at) {
        // Recurse to the children.
        typedef BoolTerm::PtrVector::const_iterator BtIter;
        for (BtIter i = at->_terms.begin(), e = at->_terms.end(); i != e; ++i) {
            numEdges += _addOnEqEdges(*i, outer, g);
        }
        return numEdges;
    }
    std::pair<ColumnRef::Ptr, ColumnRef::Ptr> c = getEqColumnRefs(on);
    if (!c.first) {
        // on is not an equality predicate between two column references
        return 0;
    }
    // Lookup column references in graphs being joined together
    std::vector<Vertex*> const& a1 = _map.find(*c.first);
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " found vertex a1 " << util::printable(a1) << " for column:" << *c.first);
    std::vector<Vertex*> const& b1 = g._map.find(*c.first);
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " found vertex b1 " << util::printable(b1) << " for column:" << *c.first);
    std::vector<Vertex*> const& a2 = _map.find(*c.second);
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " found vertex a2 " << util::printable(a2) << " for column:" << *c.second);
    std::vector<Vertex*> const& b2 = g._map.find(*c.second);
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " found vertex b2 " << util::printable(b2) << " for column:" << *c.second);
    if ((!a1.empty() && !b1.empty()) || (!a2.empty() && !b2.empty())) {
        // At least one column reference was found in both graphs
        QueryTemplate qt;
        if (a1.empty()) {
            c.first->renderTo(qt);
        } else {
            c.second->renderTo(qt);
        }
        throw QueryNotEvaluableError("Column reference " + qt.sqlFragment() + " is ambiguous");
    }
    if ((a1.empty() && b1.empty()) || (a2.empty() && b2.empty())) {
        // At least one column reference wasn't found
        return 0;
    }
    if ((!a1.empty() && !a2.empty()) || (!b1.empty() && !b2.empty())) {
        // Both column references were found in the same graph. The predicate
        // cannot be used for partition inference if it comes from the ON
        // clause of an outer join. To see why, consider the following query:
        //
        // SELECT * FROM (A JOIN B) LEFT JOIN C ON A.id = B.id AND B.id = C.id;
        //
        // This query can return rows with A.id != B.id, in which case columns
        // from C will be filled in with NULLs. On the other hand, if the query
        // is:
        //
        // SELECT * FROM A LEFT JOIN B ON A.id = B.id;
        //
        // then the predicate is usable for partition inference, since all
        // results will satisfy A.id = B.id OR B.id IS NULL, and checking
        // whether or not a row r from A matches any rows in B only requires
        // looking at rows from B that have the same partition as r.
        if (outer) {
            return 0;
        }
    }
    // Both column references were found in different graphs, or they were
    // found in the same graph but the equality predicate was not extracted
    // from the ON clause of an outer join.
    //
    // Get the list of vertices that each column reference maps to, and add
    // edges between each possible vertex pair.
    std::vector<Vertex*> const& v1 = a1.empty() ? b1 : a1;
    std::vector<Vertex*> const& v2 = a2.empty() ? b2 : a2;
    typedef std::vector<Vertex*>::const_iterator VertIter;
    for (VertIter i1 = v1.begin(), e1 = v1.end(); i1 != e1; ++i1) {
        for (VertIter i2 = v2.begin(), e2 = v2.end(); i2 != e2; ++i2) {
            numEdges += addEqEdge(c.first->getColumn(), c.second->getColumn(), outer, *i1, *i2);
        }
    }

    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " returning numEdges:" << numEdges);
    return numEdges;
}

/// `_addNaturalEqEdges` adds an edge for each (implicit) admissible equality
/// predicate in the natural join between table references from this graph and
/// `g`. The number of admissible predicates is returned.
size_t RelationGraph::_addNaturalEqEdges(bool outer, RelationGraph& g) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    typedef std::vector<std::string>::const_iterator ColIter;
    typedef std::vector<Vertex*>::const_iterator VertIter;

    // Find interesting unqualified column names that are shared between
    // the vertices of this graph and g.
    std::vector<std::string> const cols = _map.computeCommonColumns(g._map);
    std::string const _;  // an empty string
    size_t numEdges = 0;
    for (ColIter c = cols.begin(), e = cols.end(); c != e; ++c) {
        // Lookup the vertices for each shared column, and add edges between
        // each possible vertex pair.
        ColumnRef const cr(_, _, *c);
        std::vector<Vertex*> const& v1 = _map.find(cr);
        std::vector<Vertex*> const& v2 = g._map.find(cr);
        for (VertIter i1 = v1.begin(), e1 = v1.end(); i1 != e1; ++i1) {
            for (VertIter i2 = v2.begin(), e2 = v2.end(); i2 != e2; ++i2) {
                numEdges += addEqEdge(*c, *c, outer, *i1, *i2);
            }
        }
    }
    return numEdges;
}

/// `_addUsingEqEdges` adds an edge for each admissible equality predicate
/// implied by the USING clause of a join between table references from this
/// graph and `g`. The number of admissible predicates is returned.
size_t RelationGraph::_addUsingEqEdges(ColumnRef const& c, bool outer, RelationGraph& g) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    typedef std::vector<Vertex*>::const_iterator VertIter;

    if (!c.getDb().empty() || !c.getTable().empty()) {
        throw QueryNotEvaluableError("USING clause contains qualified column name");
    }
    // Lookup the vertices for the unqualified column reference in both graphs,
    // and add edges for each possible vertex pair.
    std::vector<Vertex*> const& v1 = _map.find(c);
    std::vector<Vertex*> const& v2 = g._map.find(c);
    size_t numEdges = 0;
    for (VertIter i1 = v1.begin(), e1 = v1.end(); i1 != e1; ++i1) {
        for (VertIter i2 = v2.begin(), e2 = v2.end(); i2 != e2; ++i2) {
            numEdges += addEqEdge(c.getColumn(), c.getColumn(), outer, *i1, *i2);
        }
    }
    return numEdges;
}

/// `_addWhereEqEdges` adds an edge for each admissible top-level equality
/// predicate extracted from the WHERE clause of a query. The number of
/// admissible predicates is returned.
size_t RelationGraph::_addWhereEqEdges(BoolTerm::Ptr where) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << ", where:" << *where);
    size_t numEdges = 0;
    where = findFirstNonTrivialChild(where);
    AndTerm::Ptr at = std::dynamic_pointer_cast<AndTerm>(where);
    if (at) {
        // Recurse to the children.
        typedef BoolTerm::PtrVector::const_iterator BtIter;
        for (BtIter i = at->_terms.begin(), e = at->_terms.end(); i != e; ++i) {
            numEdges += _addWhereEqEdges(*i);
        }
        return numEdges;
    }
    std::pair<ColumnRef::Ptr, ColumnRef::Ptr> c = getEqColumnRefs(where);
    if (!c.first) {
        // where is not an equality predicate between two column references
        return 0;
    }
    LOGS(_log, LOG_LVL_TRACE, "_addWhereEqEdges first=" << *(c.first) << " second=" << *(c.second));
    // Lookup the vertices for each column reference,
    // and add edges for each possible vertex pair.
    std::vector<Vertex*> const& v1 = _map.find(*c.first);
    std::vector<Vertex*> const& v2 = _map.find(*c.second);
    typedef std::vector<Vertex*>::const_iterator VertIter;
    for (VertIter i1 = v1.begin(), e1 = v1.end(); i1 != e1; ++i1) {
        for (VertIter i2 = v2.begin(), e2 = v2.end(); i2 != e2; ++i2) {
            numEdges += addEqEdge(c.first->getColumn(), c.second->getColumn(), false, *i1, *i2);
        }
    }
    return numEdges;
}

/// `_addSpEdges` creates a graph edge for each admissible top-level spatial
/// predicate extracted from the given boolean term. The number of admissible
/// predicates is returned.
size_t RelationGraph::_addSpEdges(BoolTerm::Ptr bt) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__ << " boolTerm:" << *bt);
    size_t numEdges = 0;
    bt = findFirstNonTrivialChild(bt);
    AndTerm::Ptr at = std::dynamic_pointer_cast<AndTerm>(bt);
    if (at) {
        // Recurse to the children.
        typedef BoolTerm::PtrVector::const_iterator BtIter;
        for (BtIter i = at->_terms.begin(), e = at->_terms.end(); i != e; ++i) {
            numEdges += _addSpEdges(*i);
        }
        return numEdges;
    }

    BoolFactor::Ptr bf = std::dynamic_pointer_cast<BoolFactor>(bt);
    if (!bf || bf->_terms.size() != 1 || bf->_hasNot) {
        // If our BoolFactor has a 'NOT', then it is querying *outside* the region specified, and we can't
        // turn it into a join edge.
        return 0;
    }
    CompPredicate::Ptr cp = std::dynamic_pointer_cast<CompPredicate>(bf->_terms.front());
    if (!cp) {
        return 0;
    }

    // Try to extract a scisql_angSep() and numeric threshold from the comparison predicate.
    std::pair<FuncExpr::Ptr, double> const angSepJoin = getAngSepJoin(*cp);

    // If that fails, try equivalent point in circle: scisql_s2PtInCircle(lon1, lat1, lon2, lat2, radius) = 1.
    auto const [fe, angSep] = angSepJoin.first ? angSepJoin : getPtInCircleJoin(*cp);

    if (!fe || !std::isfinite(angSep)) {
        // Not angSep or PtInCircle; give up
        return 0;
    }

    // Extract column references from fe. Both scisql_angSep() and scisql_s2PtInCircle() take two
    // coordinate pairs as their first four arguments.
    ValueExprPtrVector::const_iterator j = fe->params.begin();
    ColumnRef::Ptr cr[4];
    Vertex* v[4];
    for (int i = 0; i < 4; ++i) {
        cr[i] = getColumnRef(*j++);
        if (!cr[i]) {
            // Argument i is not a column reference
            return 0;
        }
        std::vector<Vertex*> const& vv = _map.find(*cr[i]);
        if (vv.size() != 1) {
            // Column reference not found, or references multiple vertices.
            return 0;
        }
        v[i] = vv.front();
    }

    // For the predicate to be admissible, the columns in each coordinate
    // pair must come from the same table reference. Additionally, the two
    // coordinate pairs must come from different table references.
    if (v[0] != v[1] || v[2] != v[3] || v[0] == v[2]) {
        return 0;
    }

    // Check that both column pairs were found in tables that can be joined
    // (either director, OR child with spatial coordinates).
    SpatialTableInfo const* t1 = dynamic_cast<SpatialTableInfo const*>(v[0]->info);
    SpatialTableInfo const* t2 = dynamic_cast<SpatialTableInfo const*>(v[2]->info);
    if (!t1 || !t2 || !t1->hasSpatialCols() || !t2->hasSpatialCols()) {
        return 0;
    }

    // Check that the arguments map to the proper spatial columns
    if (cr[0]->getColumn() != t1->lon || cr[1]->getColumn() != t1->lat || cr[2]->getColumn() != t2->lon ||
        cr[3]->getColumn() != t2->lat) {
        return 0;
    }

    // Check that both tables share the same partitioning
    if (t1->partitioningId != t2->partitioningId) {
        return 0;
    }

    // Finally, add an edge between v[0] and v[2].
    v[0]->insert(Edge(v[2], angSep));
    v[2]->insert(Edge(v[0], angSep));
    return 1;
}

/// `_fuse` fuses the relation graph `g` into this one, adding edges
/// for all admissible join predicates extracted from the given join
/// parameters. `g` is emptied as a result.
void RelationGraph::_fuse(JoinRef::Type joinType, bool natural, JoinSpec::Ptr const& joinSpec,
                          RelationGraph& g) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    if (this == &g) {
        throw std::logic_error("A RelationGraph cannot be join()ed with itself.");
    }
    verifyJoin(joinType, natural, joinSpec);
    // Deal with unpartitioned relations
    if (empty()) {
        if (g.empty()) {
            // Arbitrary joins are allowed between unpartitioned relations,
            // and there is no need to store any information about them.
            return;
        }
        // In general, "A LEFT JOIN B" is not evaluable if A is unpartitioned
        // and B is partitioned. While there are specific cases that do work
        // (e.g. "A LEFT JOIN B ON FALSE"), the effort to detect them does not
        // seem worthwhile.
        if (joinType == JoinRef::LEFT) {
            throw QueryNotEvaluableError(
                    "Query contains a LEFT JOIN between unpartitioned and "
                    "partitioned tables.");
        }
        swap(g);
        return;
    } else if (g.empty()) {
        // In general, "A RIGHT JOIN B" is not evaluable if A is partitioned
        // and B is unpartitioned.
        if (joinType == JoinRef::RIGHT) {
            throw QueryNotEvaluableError(
                    "Query contains a RIGHT JOIN between partitioned and "
                    "unpartitioned tables.");
        }
        return;
    }
    bool const outer = isOuterJoin(joinType);
    size_t numEdges = 0;
    std::vector<std::string> usingCols;
    if (natural) {
        numEdges += _addNaturalEqEdges(outer, g);
    } else if (joinSpec && joinSpec->getUsing()) {
        ColumnRef const& c = *joinSpec->getUsing();
        numEdges += _addUsingEqEdges(c, outer, g);
        usingCols.push_back(c.getColumn());
    } else if (joinSpec && joinSpec->getOn()) {
        numEdges += _addOnEqEdges(joinSpec->getOn(), outer, g);
    }
    if (outer && numEdges == 0) {
        // For outer joins, require the presence of at least one admissible
        // join predicate. Doing this means that determining whether or not
        // a row from the left and/or right relation of an outer join has a
        // match on the right/left only requires looking at data from the
        // same partition. For inner joins, admissible predicates can be
        // provided later (e.g. in the WHERE clause).
        throw QueryNotEvaluableError("Unable to evaluate query by joining only partition-local data");
    }
    // Splice g into this graph.
    LOGS(_log, LOG_LVL_TRACE,
         __FUNCTION__ << " (" << this << ") splicing in verticies from (" << &g
                      << "): " << util::printable(g._vertices));
    _vertices.splice(_vertices.end(), g._vertices);
    _map.fuse(g._map, natural, usingCols);
    // Add spatial edges
    if (!outer && joinSpec && joinSpec->getOn()) {
        _addSpEdges(joinSpec->getOn());
    }
}

/// This constructor creates a relation graph for a single partitioned
/// table reference.
/// `matchAngSep` - assumed angular separation for match tables
RelationGraph::RelationGraph(TableRef& tr, TableInfo const* info) : _query(0) {
    typedef std::vector<ColumnRefConstPtr>::const_iterator Iter;

    if (!info) {
        return;
    } else if (info->kind != TableInfo::MATCH) {
        LOGS(_log, LOG_LVL_TRACE, "RelationGraph ctor: non-match table tr=\"" << tr << "\" info=" << *info);
        _vertices.push_back(Vertex(tr, info));
        ColumnVertexMap m(_vertices.front());
        _map.swap(m);
    } else {
        double matchAngSep = static_cast<MatchTableInfo const&>(*info).angSep;
        LOGS(_log, LOG_LVL_TRACE,
             "RelationGraph ctor: match table tr=\"" << tr << "\" info=" << *info
                                                     << " matchAngSep=" << matchAngSep);
        // Decompose match table references into a pair of vertices - one for
        // each foreign key in the match table.
        _vertices.push_back(Vertex(tr, info));
        _vertices.push_back(Vertex(tr, info));
        // Create a spatial edge between the vertex pair. Note that if the
        // match table metadata included the maximum angular separation between
        // matched entities, it could be used instead of the partition overlap
        // below (the latter is an upper bound on the former).
        _vertices.front().insert(Edge(&_vertices.back(), matchAngSep));
        _vertices.back().insert(Edge(&_vertices.front(), matchAngSep));
        // Split column references for the match table reference across vertices.
        std::vector<ColumnRefConstPtr> refs = info->makeColumnRefs(tr.getAlias());
        std::sort(refs.begin(), refs.end(), ColumnRefLt());
        Iter begin = refs.begin();
        Iter middle = begin;
        Iter end = refs.end();
        for (; middle != end; ++middle) {
            if ((*middle)->getColumn() != refs.front()->getColumn()) {
                break;
            }
        }
        ColumnVertexMap m1(_vertices.front(), begin, middle);
        ColumnVertexMap m2(_vertices.back(), middle, end);
        std::vector<std::string> _;  // an empty column name list
        m1.fuse(m2, false, _);
        _map.swap(m1);
    }
}

/// This constructor creates a relation graph for a `TableRef`
/// and its constituent joins.
RelationGraph::RelationGraph(TableRef::Ptr const& tr, TableInfoPool& pool) : _query(0) {
    if (!tr) {
        throw std::logic_error(
                "Parser/query analysis bug: NULL TableRef pointer "
                "passed to RelationGraph constructor.");
    }
    LOGS(_log, LOG_LVL_TRACE, "RelationGraph ctor: tr=" << *tr);

    // Create a graph for the left-most table in a join sequence.
    RelationGraph g(*tr, pool.get(tr->getDb(), tr->getTable()));
    // Process remaining tables in the JOIN sequence. Note that joins are
    // left-associative in the absence of parentheses, i.e. "A JOIN B JOIN C"
    // is equivalent to "(A JOIN B) JOIN C", and that relation graphs are
    // built in join precedence order. This is important for proper column
    // reference resolution - for instance, an unqualified column reference
    // "foo" might be unambiguous in the ON clause of "A JOIN B", but ambiguous
    // in the ON clause for "(A JOIN B) JOIN C".
    JoinRefPtrVector const& joins = tr->getJoins();
    typedef JoinRefPtrVector::const_iterator Iter;
    for (Iter i = joins.begin(), e = joins.end(); i != e; ++i) {
        JoinRef& j = **i;
        RelationGraph tmp(j.getRight(), pool);
        g._fuse(j.getJoinType(), j.isNatural(), j.getSpec(), tmp);
    }
    swap(g);
}

namespace {

/// A singly-linked list of vertices, with link storage embedded directly
/// in the Vertex struct. This allows relation graph traversal to proceed
/// without memory allocation.
struct VertexQueue {
    Vertex* head;  // unowned
    Vertex* tail;  // unowned

    VertexQueue() : head(0), tail(0) {}

    /// `dequeue` removes and returns a vertex from the queue. If the queue is
    /// empty, a null pointer is returned.
    Vertex* dequeue() {
        if (head) {
            Vertex* v = head;
            head = head->next;
            if (!head) {
                tail = 0;
            }
            v->next = 0;
            return v;
        }
        return 0;
    }

    /// `enqueue` inserts a vertex into the queue. If the vertex is already in
    /// the queue, there is no effect.
    void enqueue(Vertex* v) {
        if (v->next || v == tail) {
            // v is already in the queue
            return;
        }
        if (!head) {
            head = tail = v;
        } else {
            tail->next = v;
            tail = v;
        }
    }
};

/// dump graph
void dumpGraph(std::list<Vertex> const& vertices) {
    if (LOG_CHECK_LVL(_log, LOG_LVL_TRACE)) {
        LOGS(_log, LOG_LVL_TRACE, "RelationGraph:");
        std::map<Vertex const*, int> vtxId;
        for (auto&& vtx : vertices) {
            int id = vtxId.size();
            vtxId[&vtx] = id;
            LOGS(_log, LOG_LVL_TRACE,
                 "   vertex " << id << " info=" << *vtx.info << " overlap=" << vtx.overlap);
        }
        for (auto&& vtx : vertices) {
            for (auto&& edge : vtx.edges) {
                LOGS(_log, LOG_LVL_TRACE,
                     "   edge " << vtxId[&vtx] << " <-> " << vtxId[edge.vertex] << " angSep=" << edge.angSep);
            }
        }
    }
}

/// `computeMinimumOverlap` visits every vertex linked to `v` via one or more
/// paths and computes its minimum required overlap.
void computeMinimumOverlap(Vertex& vtx) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    typedef std::vector<Edge>::const_iterator Iter;

    VertexQueue q;
    // The required overlap for the initial vertex is 0.
    vtx.overlap = 0;
    for (Vertex* v = &vtx; v != nullptr; v = q.dequeue()) {
        LOGS(_log, LOG_LVL_TRACE, "Node " << v->info->table << " current=" << v->overlap);
        // Loop over edges incident to v.
        for (Iter e = v->edges.begin(), end = v->edges.end(); e != end; ++e) {
            Vertex* u = e->vertex;
            double const prevRequiredOverlap = u->overlap;
            // Child tables have no available overlap and directors have
            // available overlap equal to the partition overlap. Match table
            // joins require no overlap on one side of a 3-way equi-join. We
            // enforce this by only allowing overlap if we are reaching a match
            // table vertex from another match table vertex. This works because
            // we never create relation graph edges between different match
            // table references, i.e. a match → match edge will always be
            // between the pair of vertices created for a single match table
            // reference.
            double availableOverlap = 0.0;
            if (u->info->kind == TableInfo::DIRECTOR) {
                availableOverlap = static_cast<DirTableInfo const&>(*u->info).overlap;
            } else if (u->info->kind == TableInfo::MATCH && v->info->kind == TableInfo::MATCH) {
                availableOverlap = static_cast<MatchTableInfo const&>(*u->info).angSep;
            }
            // The overlap required for u is the overlap required for v plus
            // the angular separation threshold of the edge between them.
            double requiredOverlap = v->overlap;
            if (e->isSpatial()) {
                requiredOverlap += e->angSep;
            }
            LOGS(_log, LOG_LVL_TRACE,
                 " to " << u->info->table << " available=" << availableOverlap
                        << " required=" << requiredOverlap);
            // If requiredOverlap is greater than or equal to the previously
            // computed required overlap for u, then there is no need to visit
            // u again. This is because the current path between the initial
            // vertex and u does not have a strictly smaller sum of angular
            // separations, so any path to vertices reachable from u containing
            // the current path as a prefix will have an angular sum greater
            // than or equal to the one obtained by substituting the previous
            // path to u as the prefix. Note that the required overlap for an
            // unvisited vertex is ∞.
            //
            // If requiredOverlap is greater than the available overlap for u,
            // then either the query is not evaluable or we will reach u via
            // some other path that has smaller required overlap, so again
            // there is no reason to visit u.
            if (requiredOverlap <= availableOverlap && requiredOverlap < prevRequiredOverlap) {
                // Set the required overlap for u and add it to the
                // vertex visitation queue.
                u->overlap = requiredOverlap;
                q.enqueue(u);
                LOGS(_log, LOG_LVL_TRACE, " (updated and queued)");
            }
        }
    }
}

/// `isEvaluable` returns `true` if no graph vertex requires infinite overlap.
bool isEvaluable(std::list<Vertex> const& vertices) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    dumpGraph(vertices);
    typedef std::list<Vertex>::const_iterator Iter;
    for (Iter v = vertices.begin(), e = vertices.end(); v != e; ++v) {
        if (std::isinf(v->overlap)) {
            LOGS(_log, LOG_LVL_TRACE, "Evaluable: FALSE vertex=" << v->info->table);
            return false;
        }
    }
    LOGS(_log, LOG_LVL_TRACE, "Evaluable: TRUE");
    return true;
}

/// @return `true` if the plan stays within the overlap limit and can avoid duplicate rows.
bool isSubChunkable(std::list<Vertex> const& vertices) {
    size_t numOverlap = 0;
    bool confined = false;
    for (auto const& v : vertices) {
        if (v.info->kind == TableInfo::DIRECTOR && v.overlap > 0.0) ++numOverlap;
        if (!v.nullSupplying && v.overlap == 0.0 &&
            (v.info->kind == TableInfo::DIRECTOR || v.info->kind == TableInfo::CHILD)) {
            confined = true;
        }
    }
    if (numOverlap > RelationGraph::MAX_TABLE_REFS_WITH_OVERLAP) return false;
    return numOverlap == 0 || confined;
}

/// @return `true` if no director on an outer join's null-supplying side needs overlap.
bool isOuterJoinSafe(std::list<Vertex> const& vertices) {
    return std::none_of(vertices.begin(), vertices.end(), [](Vertex const& v) {
        return v.nullSupplying && v.info->kind == TableInfo::DIRECTOR && v.overlap != 0.0;
    });
}

/// `resetVertices` sets the required overlap of all graph vertices to ∞.
void resetVertices(std::list<Vertex>& vertices) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    typedef std::list<Vertex>::iterator Iter;
    for (Iter v = vertices.begin(), e = vertices.end(); v != e; ++v) {
        v->overlap = std::numeric_limits<double>::infinity();
    }
}

}  // anonymous namespace

/// `_validate` searches for a graph traversal that proves the input query
/// is evaluable.
bool RelationGraph::_validate(query::SecIdxRestrictorVecPtr const& secIdxRestrictors,
                              query::AreaRestrictorVecPtr const& areaRestrictors) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    // Prefer index-restricted tables, then area-restricted tables, then the rest.
    std::vector<Vertex*> starts;
    auto addCandidate = [&](Vertex* vertex) {
        if (vertex->info->kind != TableInfo::MATCH &&
            std::find(starts.begin(), starts.end(), vertex) == starts.end()) {
            starts.push_back(vertex);
        }
    };
    auto addCandidatesForColumn = [&](query::ColumnRef const& source) {
        for (auto* vertex : _map.find(source)) {
            addCandidate(vertex);
        }
    };

    if (secIdxRestrictors) {
        for (auto const& restrictor : *secIdxRestrictors) {
            if (auto const source = restrictor->getSourceColumnRef()) addCandidatesForColumn(*source);
        }
    }
    if (areaRestrictors) {
        for (auto const& restrictor : *areaRestrictors) {
            for (auto const& source : restrictor->getSourceColumnRefs()) {
                if (source) addCandidatesForColumn(*source);
            }
        }
    }
    for (auto& vertex : _vertices) {
        addCandidate(&vertex);
    }

    // Try candidates in the order above. Returning here takes the first plan that passes all three checks.
    bool splitsOuterJoin = false;
    Vertex* fallback = nullptr;
    for (auto* start : starts) {
        resetVertices(_vertices);
        computeMinimumOverlap(*start);

        if (!isEvaluable(_vertices)) continue;

        if (!isOuterJoinSafe(_vertices)) {
            splitsOuterJoin = true;
            continue;
        }

        if (isSubChunkable(_vertices)) return true;

        if (fallback == nullptr) fallback = start;
    }
    if (fallback != nullptr) {
        // No candidate passed. Restore the first that passed our locality and outer join checks and let
        // rewrite() handle this (if possible).
        resetVertices(_vertices);
        computeMinimumOverlap(*fallback);
        return true;
    }
    if (splitsOuterJoin) {
        throw QueryNotEvaluableError("Cannot safely evaluate this combination of outer and spatial joins");
    }
    if (starts.empty()) {
        // Accept an empty graph or one match table (two vertices)
        return _vertices.empty() || _vertices.size() == 2;
    }
    return false;
}

RelationGraph::RelationGraph(SelectStmt& stmt, TableInfoPool& pool,
                             query::SecIdxRestrictorVecPtr secIdxRestrictors,
                             query::AreaRestrictorVecPtr areaRestrictors)
        : _query(&stmt) {
    LOGS(_log, LOG_LVL_TRACE, "RelationGraph ctor: stmt=" << stmt.getQueryTemplate());

    // Check that at least one thing is being selected.
    if (!stmt.getSelectList().getValueExprList() || stmt.getSelectList().getValueExprList()->empty()) {
        throw QueryNotEvaluableError("Query has no select list");
    }
    // Check that the FROM clause isn't empty.
    TableRefList const& refs = stmt.getFromList().getTableRefList();
    if (refs.empty()) {
        throw QueryNotEvaluableError("Query must include at least one table reference");
    }
    // Build a graph for the first entry in the from list
    RelationGraph g(refs.front(), pool);
    // "SELECT ... FROM A, B, C, ..." is equivalent to
    // "SELECT ... FROM ((A CROSS JOIN B) CROSS JOIN C) ..."
    typedef TableRefList::const_iterator Iter;
    for (Iter i = ++refs.begin(), e = refs.end(); i != e; ++i) {
        RelationGraph tmp(*i, pool);
        g._fuse(JoinRef::CROSS, false, JoinSpec::Ptr(), tmp);
    }
    // Track references that may be absent from an outer-join result (the NULL-supplying side).
    auto const nullSupplying = stmt.getFromList().findNullSupplyingTables();
    for (auto& vertex : g._vertices) vertex.nullSupplying = nullSupplying.contains(&vertex.tr);
    // Add edges for admissible join predicates extracted from the
    // WHERE clause
    if (stmt.hasWhereClause()) {
        BoolTerm::Ptr where = stmt.getWhereClause().getRootTerm();
        LOGS(_log, LOG_LVL_TRACE, "Before _addWhereEqEdges");
        g._dumpGraph();
        g._addWhereEqEdges(where);
        LOGS(_log, LOG_LVL_TRACE, "After _addWhereEqEdges");
        g._dumpGraph();
        g._addSpEdges(where);
        LOGS(_log, LOG_LVL_TRACE, "After _addSpEdges");
        g._dumpGraph();
    }

    g._dumpGraph();

    if (!g._validate(secIdxRestrictors, areaRestrictors)) {
        throw QueryNotEvaluableError(
                "Query involves partitioned table joins that Qserv does not "
                "know how to evaluate using only partition-local data");
    }

    swap(g);
}

query::SecIdxRestrictorVecPtr RelationGraph::makeDispatchSecIdxRestrictors(
        query::SecIdxRestrictorVecPtr const& restrictors) const {
    if (!restrictors) return nullptr;
    query::SecIdxRestrictorVec local;
    for (auto const& restrictor : *restrictors) {
        auto const source = restrictor->getSourceColumnRef();
        auto const* vertices = source ? &_map.find(*source) : nullptr;
        if (vertices == nullptr || vertices->empty()) {
            // Cannot establish locality. Omit the lookup from partition selection.
            LOGS(_log, LOG_LVL_WARN,
                 "Secondary index restrictor without a table reference ignored: " << *restrictor);
            continue;
        }

        // To be local, all matches must require 0 overlap.
        bool const isLocal = std::all_of(vertices->begin(), vertices->end(),
                                         [](Vertex const* v) { return v->overlap == 0.0; });
        if (isLocal) {
            local.push_back(restrictor);
        } else {
            LOGS(_log, LOG_LVL_DEBUG,
                 "Cannot use secondary index restrictor " << *restrictor
                                                          << " for dispatch: overlap required");
        }
    }

    return local.empty() ? nullptr : std::make_shared<query::SecIdxRestrictorVec>(std::move(local));
}

query::DispatchAreaVec RelationGraph::makeDispatchAreas(
        query::AreaRestrictorVecPtr const& restrictors) const {
    query::DispatchAreaVec areas;
    if (!restrictors) return areas;
    for (auto const& restrictor : *restrictors) {
        double radius = std::numeric_limits<double>::infinity();
        for (auto const& source : restrictor->getSourceColumnRefs()) {
            if (!source) continue;
            auto const& vertices = _map.find(*source);
            if (vertices.empty()) continue;
            // One column ref can map to multiple vertices. We use the largest required overlap we find.
            double sourceRadius = 0.0;
            for (auto* vertex : vertices) sourceRadius = std::max(sourceRadius, vertex->overlap);
            // Update radius with the tightest bound we've found thus far.
            radius = std::min(radius, sourceRadius);
        }
        if (std::isinf(radius)) {
            LOGS(_log, LOG_LVL_WARN, "Area restrictor without a table reference ignored: " << *restrictor);
            continue;
        }
        areas.push_back({restrictor, radius});
    }
    return areas;
}

void RelationGraph::_dumpGraph() const { dumpGraph(_vertices); }

void RelationGraph::_addSubChunkFilter(QueryContext const& context) {
    for (auto const& vertex : _vertices) {
        if (!vertex.nullSupplying && vertex.info->kind == TableInfo::DIRECTOR && vertex.overlap == 0.0) {
            // A director with no required overlap (and nullSupplying = false) doesn't need a child filter.
            return;
        }
    }

    // Find a non-null-supplying child with no required overlap and a subChunkId column.
    Vertex const* child = nullptr;
    Vertex const* childWithoutSubChunkId = nullptr;
    std::shared_ptr<ColumnRef> column;
    for (auto const& vertex : _vertices) {
        if (vertex.nullSupplying || vertex.info->kind != TableInfo::CHILD || vertex.overlap != 0.0) continue;
        auto candidate = std::make_shared<ColumnRef>("", "", vertex.tr.getAlias(), SUB_CHUNK_COLUMN);
        if (context.getTableRefMatch(candidate)) {
            child = &vertex;
            column = candidate;
            break;
        }
        if (childWithoutSubChunkId == nullptr) childWithoutSubChunkId = &vertex;
    }
    if (child == nullptr && childWithoutSubChunkId == nullptr) {
        // If we allow this, we could end up with duplicates in the results.
        throw QueryNotEvaluableError("Sub-chunked JOINs require non-null-supplying director or child table");
    }
    if (child == nullptr) {
        throw QueryNotEvaluableError("Sub-chunked JOINs require a subChunkId column on child table " +
                                     childWithoutSubChunkId->info->database + "." +
                                     childWithoutSubChunkId->info->table);
    }

    // Add the filter.
    auto pred = std::make_shared<CompPredicate>();
    pred->left = query::ValueExpr::newSimple(ValueFactor::newColumnRefFactor(column));
    pred->op = CompPredicate::EQUALS_OP;
    pred->right = query::ValueExpr::newSimple(ValueFactor::newConstFactor(SUBCHUNK_TAG));
    auto factor = std::make_shared<BoolFactor>();
    factor->_terms.push_back(pred);
    if (!_query->hasWhereClause()) _query->setWhereClause(std::make_shared<query::WhereClause>());
    _query->getWhereClause().prependAndTerm(factor);
}

void RelationGraph::rewrite(SelectStmtPtrVector& outputs, QueryMapping& mapping,
                            QueryContext const& context) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    typedef std::list<Vertex>::iterator ListIter;

    if (!_query) {
        return;
    }
    if (empty()) {
        LOGS(_log, LOG_LVL_TRACE, "Input query only involves unpartitioned tables");
        // The input query only involves unpartitioned tables -
        // there is nothing to do.
        outputs.push_back(_query->clone());
        return;
    }

    LOGS(_log, LOG_LVL_TRACE, "Inserting chunk entry in QueryMapping");
    mapping.insertChunkEntry(CHUNK_TAG);
    // Find directors for which overlap is required. At the same time, rewrite
    // all table references as their corresponding chunk templates.
    std::vector<Vertex*> overlapRefs;
    for (ListIter i = _vertices.begin(), e = _vertices.end(); i != e; ++i) {
        i->rewriteAsChunkTemplate();
        if (i->info->kind == TableInfo::DIRECTOR && i->overlap > 0.0) {
            overlapRefs.push_back(&(*i));
        }
    }
    if (overlapRefs.empty()) {
        // There is no need for sub-chunking, so leave it off for now.
        //
        // Note though that it is not clear that leaving it turned off is
        // better (faster), especially since another query participating in a
        // shared scan over a particular director might require overlap,
        // meaning that creating/loading sub-chunk tables is essentially free.
        //
        // Also, if the graph contains a spatial edge that is a bridge (which
        // would have to have an angular separation threshold of zero) then this
        // strategy can require the evaluation of full chunk-chunk table cross
        // products. Though zero-distance near neighbor queries don't seem to be
        // of much use in practice, they are a vector for DOS attacks, so
        // perhaps we should reconsider.
        outputs.push_back(_query->clone());
        return;
    }
    // Use the chunk-level ref-match equi-join plan if it is enabled and the query is eligible.
    if (tryRewritingMatchEquiJoin(*_query, _vertices, overlapRefs, outputs)) {
        return;
    }
    if (overlapRefs.size() > MAX_TABLE_REFS_WITH_OVERLAP) {
        throw QueryNotEvaluableError(
                "Query contains too many table "
                "references that require overlap");
    }

    _addSubChunkFilter(context);

    // Rewrite director table references not requiring overlap as their
    // corresponding sub-chunk templates, and record the names of all
    // sub-chunked tables.
    for (ListIter i = _vertices.begin(), e = _vertices.end(); i != e; ++i) {
        if (i->info->kind == TableInfo::DIRECTOR) {
            if (i->overlap == 0.0) {
                i->rewriteAsSubChunkTemplate();
            }
            DbTable dbTable(i->info->database, i->info->table);
            LOGS(_log, LOG_LVL_TRACE, "rewrite db=" << dbTable.db << " table=" << dbTable.table);
            mapping.insertSubChunkTable(dbTable);
        }
    }
    unsigned n = static_cast<unsigned>(overlapRefs.size());
    unsigned numPermutations = 1 << n;
    // Each director requiring overlap must be rewritten as both a sub-chunk
    // template and an overlap sub-chunk template. There are 2ⁿ different
    // template permutations for n directors requiring overlap; generate them
    // all.
    for (unsigned p = 0; p < numPermutations; ++p) {
        for (unsigned i = 0; i < n; ++i) {
            if ((p & (1 << i)) != 0) {
                overlapRefs[i]->rewriteAsOverlapTemplate();
            } else {
                overlapRefs[i]->rewriteAsSubChunkTemplate();
            }
        }
        // Given the use of shared_ptr by the IR classes, we could shallow
        // copy everything except the FromList as an optimization. But then
        // code which mutates a particular SelectStmt might in fact mutate
        // many SelectStmt objects. If the IR classes were copy-on-write,
        // this wouldn't be an issue.
        outputs.push_back(_query->clone());
    }
}

void RelationGraph::swap(RelationGraph& g) {
    LOGS(_log, LOG_LVL_TRACE, __FUNCTION__);
    _vertices.swap(g._vertices);
    _map.swap(g._map);
}

}  // namespace lsst::qserv::qana
