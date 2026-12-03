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
#ifndef LSST_QSERV_REPLICA_FIXUPFILESJOB_H
#define LSST_QSERV_REPLICA_FIXUPFILESJOB_H

// System headers
#include <cstdint>
#include <functional>
#include <list>
#include <string>
#include <memory>
#include <utility>

// Qserv headers
#include "replica/jobs/FindAllJob.h"
#include "replica/jobs/Job.h"

// Forward declarations
namespace lsst::qserv::replica {
class Controller;
}  // namespace lsst::qserv::replica

// This header declarations
namespace lsst::qserv::replica {

/**
 * The structure FixUpFilesJobResult represents a combined result received
 * from worker services upon a completion of the job.
 */
struct FixUpFilesJobResult {
    FindAllJobResult replicaData;
};

/**
 * Class FixUpFilesJob represents a tool which will fix chunk collocation within
 * a specified database family. Note that the current implementation of
 * the class won't take into consideration the minimum replication level
 * (if any) configured for the family. Also note that as a results of
 * the ('fixup') operation chunks may get a higher number of replicas
 * then others (not affected by the operation).
 */
class FixUpFilesJob : public Job {
public:
    /// The function type for notifications on the completion of the request
    typedef std::function<void(std::shared_ptr<FixUpFilesJob>)> CallbackType;

    /// @return the unique name distinguishing this class from other types of jobs
    static std::string typeName();

    /**
     * Create the job.
     *
     * @param databaseFamily The name of a database family
     * @param controller A shared pointer to the controller needed for launching requests
     * @param parentJobId An identifier of the parent job
     * @param onFinish The callback function to be called upon a completion of the job
     * @param priority Priority level of the job
     * @return pointer to the created object
     */
    static std::shared_ptr<FixUpFilesJob> create(std::string const& databaseFamily,
                                                 std::shared_ptr<Controller> const& controller,
                                                 std::string const& parentJobId, CallbackType const& onFinish,
                                                 int priority);

    FixUpFilesJob() = delete;
    FixUpFilesJob(FixUpFilesJob const&) = delete;
    FixUpFilesJob& operator=(FixUpFilesJob const&) = delete;

    virtual ~FixUpFilesJob() final = default;

    std::string const& databaseFamily() const { return _databaseFamily; }

    /**
     * Return the result of the operation.
     *
     * @note The method should be invoked only after the job has finished (primary status is set
     *  to Job::Status::FINISHED). Otherwise exception std::logic_error will be thrown
     * @note The result will be extracted from requests which have successfully finished. Please, verify
     *  the primary and extended status of the object to ensure that all requests have finished.
     * @return the data structure to be filled upon the completion of the job.
     * @throws std::logic_error if the job didn't finished at a time when the methodwas called
     */
    FixUpFilesJobResult const& getJobResult() const;

    virtual std::list<std::pair<std::string, std::string>> extendedPersistentState() const final;
    virtual std::list<std::pair<std::string, std::string>> persistentLogData() const final;

protected:
    virtual void startImpl(replica::Lock const& lock) final;
    virtual void cancelImpl(replica::Lock const& lock) final;
    virtual void notify(replica::Lock const& lock) final;

private:
    FixUpFilesJob(std::string const& databaseFamily, std::shared_ptr<Controller> const& controller,
                  std::string const& parentJobId, CallbackType const& onFinish, int priority);

    /**
     * The callback function to be invoked on a completion of the precursor job
     * which harvests chunk disposition across relevant worker nodes.
     */
    void _onPrecursorJobFinish();

    // Input parameters

    std::string const _databaseFamily;
    CallbackType _onFinish;  /// @note is reset when the job finishes

    /// The chained job to be completed first in order to figure out replica disposition.
    std::shared_ptr<FindAllJob> _findAllJob;

    /// The result of the operation (gets updated as requests are finishing)
    FixUpFilesJobResult _jobResult;
};

}  // namespace lsst::qserv::replica

#endif  // LSST_QSERV_REPLICA_FIXUPFILESJOB_H
