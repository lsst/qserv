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
#ifndef LSST_QSERV_FIXUPFILESAPP_H
#define LSST_QSERV_FIXUPFILESAPP_H

// System headers
#include <memory>
#include <string>

// Qserv headers
#include "replica/apps/Application.h"

// Forward declarations
namespace lsst::qserv::replica {
class Controller;
}  // namespace lsst::qserv::replica

// This header declarations
namespace lsst::qserv::replica {

/**
 * Class FixUpFilesApp implements the one-job Replication Controller which
 * launches one fix-up job to correct inconsistencies in the worker tables.
 */
class FixUpFilesApp : public Application {
public:
    /**
     * The factory method is the only way of creating objects of this class
     * because of the very base class's inheritance from 'enable_shared_from_this'.
     * @param argc The number of command-line arguments.
     * @param argv The vector of command-line arguments.
     */
    static std::shared_ptr<FixUpFilesApp> create(int argc, char* argv[]);

    FixUpFilesApp() = delete;
    FixUpFilesApp(FixUpFilesApp const&) = delete;
    FixUpFilesApp& operator=(FixUpFilesApp const&) = delete;
    virtual ~FixUpFilesApp() final = default;

protected:
    virtual int runImpl() final;

private:
    FixUpFilesApp(int argc, char* argv[]);

    /// The controller for launching operations with the Replication system services.
    std::shared_ptr<Controller> _controller;
};

}  // namespace lsst::qserv::replica

#endif /* LSST_QSERV_FIXUPFILESAPP_H */
