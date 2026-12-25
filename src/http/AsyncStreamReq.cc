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
#include "http/AsyncStreamReq.h"

#include <stdexcept>

using namespace std;
namespace asio = boost::asio;

namespace lsst::qserv::http {

shared_ptr<AsyncStreamReq> AsyncStreamReq::create(asio::io_service& io_service, CallbackType const& onFinish,
                                                  DataCallbackType const& onData, http::Method method,
                                                  string const& url, string const& data,
                                                  unordered_map<string, string> const& headers) {
    return _create(AsyncReq::create(io_service, nullptr, method, url, data, headers), onFinish, onData);
}

shared_ptr<AsyncStreamReq> AsyncStreamReq::create(asio::io_service& io_service, CallbackType const& onFinish,
                                                  DataCallbackType const& onData, http::Method method,
                                                  GetHostPort const& getHostPort, string const& target,
                                                  string const& data,
                                                  unordered_map<string, string> const& headers) {
    return _create(AsyncReq::create(io_service, nullptr, method, getHostPort, target, data, headers),
                   onFinish, onData);
}

AsyncStreamReq::AsyncStreamReq(shared_ptr<AsyncReq> const& req, CallbackType const& onFinish,
                               DataCallbackType const& onData)
        : _req(req), _onFinish(onFinish), _onData(onData) {}

shared_ptr<AsyncStreamReq> AsyncStreamReq::_create(shared_ptr<AsyncReq> const& req,
                                                   CallbackType const& onFinish,
                                                   DataCallbackType const& onData) {
    if (!onData) throw invalid_argument("AsyncStreamReq::create requires a data callback");
    auto result = shared_ptr<AsyncStreamReq>(new AsyncStreamReq(req, onFinish, onData));
    req->_streamRes = make_unique<boost::beast::http::response_parser<boost::beast::http::buffer_body>>();
    req->_streamRes->body_limit(boost::none);
    req->_streamBuffer = make_unique<array<char, AsyncReq::_CHUNK_SIZE_BYTES>>();
    weak_ptr<AsyncStreamReq> weak = result;
    req->_onData = [weak](char const* data, size_t size) {
        if (auto self = weak.lock()) self->_deliver(data, size);
    };
    return result;
}

void AsyncStreamReq::_arm() {
    lock_guard<mutex> const lock(_req->_mtx);
    if (_req->_state == State::CREATED) {
        _req->_onFinish = [self = shared_from_this()](shared_ptr<AsyncReq> const&) { self->_completed(); };
    }
}

void AsyncStreamReq::_deliver(char const* data, size_t size) {
    DataCallbackType onData;
    {
        lock_guard<mutex> const lock(_callbackMtx);
        onData = _onData;
    }
    if (onData) onData(shared_from_this(), data, size);
}

void AsyncStreamReq::_completed() {
    CallbackType onFinish;
    {
        lock_guard<mutex> const lock(_callbackMtx);
        onFinish = move(_onFinish);
        _onData = nullptr;
    }
    if (onFinish) onFinish(shared_from_this());
}

void AsyncStreamReq::start() {
    _arm();
    _req->start();
}

bool AsyncStreamReq::cancel() {
    _arm();
    return _req->cancel();
}

}  // namespace lsst::qserv::http
