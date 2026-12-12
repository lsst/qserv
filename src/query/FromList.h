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
 * @author Daniel L. Wang, SLAC
 */

#ifndef LSST_QSERV_QUERY_FROMLIST_H
#define LSST_QSERV_QUERY_FROMLIST_H

// System headers
#include <iosfwd>
#include <memory>
#include <string>
#include <unordered_set>

// Local headers
#include "query/TableRef.h"

// Forward declarations
namespace lsst::qserv::query {

// FromList is a representation of SQL FROM.
class FromList {
public:
    typedef std::shared_ptr<FromList> Ptr;
    explicit FromList(TableRefListPtr p) : _tableRefs(p) {}
    ~FromList() {}
    /// @return a list of TableRef that occur
    TableRefList& getTableRefList() { return *_tableRefs; }
    /// @return a list of TableRef that occur
    TableRefList const& getTableRefList() const { return *_tableRefs; }

    /// Find NULL-supplying table references in this FROM list.
    ///
    /// A table reference is considered 'NULL-supplying' in an outer JOIN if its columns get filled with NULL
    /// in unmatched result rows. Each join combines preceding tables and joins with its right operand. For
    /// example, in `A LEFT JOIN B RIGHT JOIN C`:
    ///   LEFT JOIN B   -> B is NULL-supplying.
    ///   RIGHT JOIN C  -> the left operand (A LEFT JOIN B) is NULL-supplying
    /// As a result, A and B are NULL-supplying, while C is not.
    ///
    /// @return NULL-supplying table references pointing into this FROM list.
    /// @throws std::logic_error If the table list or a table reference is null.
    std::unordered_set<TableRef const*> findNullSupplyingTables() const;

    /// @return a flattened string representation.
    std::string getGenerated();
    void renderTo(QueryTemplate& qt) const;

    /// Deep-copy this node
    std::shared_ptr<FromList> clone() const;
    /// Shallow copy this node, sharing its linked objects.
    std::shared_ptr<FromList> copySyntax();

    bool operator==(const FromList& rhs);

private:
    friend std::ostream& operator<<(std::ostream& os, FromList const& fromList);
    friend std::ostream& operator<<(std::ostream& os, FromList const* fromList);

    TableRefListPtr _tableRefs;
};

}  // namespace lsst::qserv::query

#endif  // LSST_QSERV_QUERY_FROMLIST_H
