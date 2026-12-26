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
#ifndef LSST_QSERV_HTTP_ASYNCSTREAMREQ_H
#define LSST_QSERV_HTTP_ASYNCSTREAMREQ_H

#include "http/AsyncReq.h"

namespace lsst::qserv::http {

/**
 * An AsyncReq-compatible HTTP client that delivers the response incrementally.
 *
 * onData is called with decoded body bytes, not HTTP transfer-encoding chunks.
 * The buffer is valid only for the duration of the callback; callbacks for one
 * request are serialized. No callback is made for an empty body. Exceptions
 * from onData finish the request with FAILED_RX and an explanatory error.
 *
 * Callbacks run on the io_service. A concurrent cancellation or expiration can
 * finish the request while an onData callback is running. onData may itself
 * cancel the request. As with AsyncReq, onFinish is posted to the io_service.
 * The default response body limit is unlimited; setMaxResponseBodySize() can
 * impose a limit over the entire decoded body.
 *
 * @code
 * auto request = AsyncStreamReq::create(
 *     io_service, onFinish,
 *     [](auto const& request, char const* data, std::size_t size) {
 *         std::cout.write(data, size);
 *     },
 *     Method::GET, "http://example.org/data");
 * request->start();
 * io_service.run();
 * @endcode
 *
 * The remaining request lifecycle, connection retries, status, and statistics
 * have the same semantics as AsyncReq. HTTPS is not supported.
 */
class AsyncStreamReq : public std::enable_shared_from_this<AsyncStreamReq> {
public:
    using HostPort = AsyncReq::HostPort;
    using GetHostPort = AsyncReq::GetHostPort;
    using State = AsyncReq::State;
    using CallbackType = std::function<void(std::shared_ptr<AsyncStreamReq> const&)>;
    using DataCallbackType =
            std::function<void(std::shared_ptr<AsyncStreamReq> const&, char const*, std::size_t)>;

    static std::string state2str(State state) { return AsyncReq::state2str(state); }

    static std::shared_ptr<AsyncStreamReq> create(
            boost::asio::io_service& io_service, CallbackType const& onFinish, DataCallbackType const& onData,
            http::Method method, std::string const& url, std::string const& data = std::string(),
            std::unordered_map<std::string, std::string> const& headers = {});

    static std::shared_ptr<AsyncStreamReq> create(
            boost::asio::io_service& io_service, CallbackType const& onFinish, DataCallbackType const& onData,
            http::Method method, GetHostPort const& getHostPort, std::string const& target,
            std::string const& data = std::string(),
            std::unordered_map<std::string, std::string> const& headers = {});

    AsyncStreamReq() = delete;
    AsyncStreamReq(AsyncStreamReq const&) = delete;
    AsyncStreamReq& operator=(AsyncStreamReq const&) = delete;

    std::string version() const { return _req->version(); }
    http::Method method() const { return _req->method(); }
    HostPort const& hostPort() const { return _req->hostPort(); }
    std::string const& target() const { return _req->target(); }
    std::string const& data() const { return _req->data(); }
    std::size_t maxResponseBodySize() const { return _req->maxResponseBodySize(); }
    unsigned int expirationIval() const { return _req->expirationIval(); }
    State state() const { return _req->state(); }
    void setMaxResponseBodySize(std::size_t bytes) { _req->setMaxResponseBodySize(bytes); }
    void setExpirationIval(unsigned int seconds) { _req->setExpirationIval(seconds); }
    void start();
    bool cancel();
    void wait() { _req->wait(); }
    std::string errorMessage() const { return _req->errorMessage(); }
    qhttp::Status responseCode() const { return _req->responseCode(); }
    std::unordered_map<std::string, std::string> const& responseHeader() const {
        return _req->responseHeader();
    }

    std::size_t errorCountResolves() const { return _req->errorCountResolves(); }
    std::size_t errorCountConnects() const { return _req->errorCountConnects(); }
    std::size_t errorCountSends() const { return _req->errorCountSends(); }
    std::size_t errorCountReceives() const { return _req->errorCountReceives(); }
    std::size_t dataTx() const { return _req->dataTx(); }
    std::size_t dataRx() const { return _req->dataRx(); }

private:
    AsyncStreamReq(std::shared_ptr<AsyncReq> const& req, CallbackType const& onFinish,
                   DataCallbackType const& onData);
    static std::shared_ptr<AsyncStreamReq> _create(std::shared_ptr<AsyncReq> const& req,
                                                   CallbackType const& onFinish,
                                                   DataCallbackType const& onData);
    void _arm();
    void _deliver(char const* data, std::size_t size);
    void _completed();

    std::shared_ptr<AsyncReq> const _req;
    std::mutex _callbackMtx;
    CallbackType _onFinish;
    DataCallbackType _onData;
};

}  // namespace lsst::qserv::http

#endif  // LSST_QSERV_HTTP_ASYNCSTREAMREQ_H
