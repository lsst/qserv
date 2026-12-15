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
#ifndef LSST_QSERV_PARTITION_CONFIGPARAMARROW_H
#define LSST_QSERV_PARTITION_CONFIGPARAMARROW_H

// System headers
#include <set>
#include <string>
#include <vector>

// This header declarations
namespace lsst::partition {

/**
 * Struct ConfigParamArrow encapsulates configuration parameters for Arrow / Parquet
 * file processing.
 */
struct ConfigParamArrow {
    /// The names of the data columns to be retrieved as defined in the partitioner configuration
    std::vector<std::string> columns;

    /// Optional parameters as defined in the partitioner configuration file
    std::set<std::string> optionalColumns;

    /// String that replaces a null value in the csv output buffer
    std::string str_null = "\\N";

    /// Delimiter used between values in csv buffer
    std::string str_delimiter = "\t";

    /// Escape character used in the CSV buffer
    std::string str_escape;

    /// If true the double quote fields in the CSV buffer
    bool quote = false;

    /// Enumeration for default handling of boolean values
    enum class ANY_BOOL_DEFAULT : int { SET_NULL = -1, SET_FALSE = 0, SET_TRUE = 1 };

    /// Default handling of boolean values
    ANY_BOOL_DEFAULT anyBoolDefault = ANY_BOOL_DEFAULT::SET_NULL;
};

}  // namespace lsst::partition

#endif  // LSST_QSERV_PARTITION_CONFIGPARAMARROW_H
