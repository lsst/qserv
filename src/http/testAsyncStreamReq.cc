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

#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>

#define BOOST_TEST_MODULE AsyncStreamReq
#include <boost/test/unit_test.hpp>

using namespace std;
using namespace std::chrono_literals;
namespace asio = boost::asio;
using namespace lsst::qserv::http;
namespace qhttp = lsst::qserv::qhttp;

namespace {

class Server {
public:
    explicit Server(function<void(asio::ip::tcp::socket&)> const& respond)
            : _acceptor(_io, {asio::ip::address_v4::loopback(), 0}), _thread([this, respond] {
                  asio::ip::tcp::socket socket(_io);
                  _acceptor.accept(socket);
                  asio::streambuf request;
                  asio::read_until(socket, request, "\r\n\r\n");
                  respond(socket);
              }) {}
    ~Server() { _thread.join(); }
    string url() const { return "http://127.0.0.1:" + to_string(_acceptor.local_endpoint().port()) + "/"; }

private:
    asio::io_service _io;
    asio::ip::tcp::acceptor _acceptor;
    thread _thread;
};

void send(asio::ip::tcp::socket& socket, string const& data) {
    boost::system::error_code ec;
    asio::write(socket, asio::buffer(data), ec);
}

}  // namespace

BOOST_AUTO_TEST_CASE(streams_before_completion_and_decodes_chunked_body) {
    promise<void> firstData;
    auto firstDataFuture = firstData.get_future();
    atomic<bool> deliveredBeforeEnd{false};
    Server server([&](auto& socket) {
        send(socket,
             "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Test: value\r\n\r\n"
             "3\r\nabc\r\n");
        deliveredBeforeEnd = firstDataFuture.wait_for(2s) == future_status::ready;
        send(socket, string("4\r\nd\0ef\r\n0\r\n\r\n", 14));
    });

    asio::io_service io;
    string received;
    size_t calls = 0;
    bool finished = false;
    auto req = AsyncStreamReq::create(
            io, [&](auto const&) { finished = true; },
            [&](auto const&, char const* data, size_t size) {
                if (calls++ == 0) firstData.set_value();
                received.append(data, size);
            },
            Method::GET, server.url());
    req->setExpirationIval(5);
    req->start();
    io.run();

    BOOST_CHECK(deliveredBeforeEnd.load());
    BOOST_CHECK(finished);
    BOOST_CHECK(req->state() == AsyncStreamReq::State::FINISHED);
    BOOST_CHECK_EQUAL(req->responseCode(), qhttp::STATUS_OK);
    BOOST_CHECK_EQUAL(req->responseHeader().at("X-Test"), "value");
    BOOST_CHECK(received == string("abcd\0ef", 7));
    BOOST_CHECK_GE(calls, 2U);
}

BOOST_AUTO_TEST_CASE(large_body_is_not_limited_by_default) {
    size_t const bodySize = 9 * 1024 * 1024;
    Server server([&](auto& socket) {
        send(socket, "HTTP/1.1 200 OK\r\nContent-Length: " + to_string(bodySize) + "\r\n\r\n");
        string const block(64 * 1024, 'x');
        for (size_t i = 0; i < bodySize / block.size(); ++i) send(socket, block);
    });
    asio::io_service io;
    size_t received = 0;
    size_t calls = 0;
    bool valid = true;
    auto req = AsyncStreamReq::create(
            io, nullptr,
            [&](auto const&, char const* data, size_t size) {
                ++calls;
                received += size;
                valid = valid && string(data, size) == string(size, 'x');
            },
            Method::GET, server.url());
    req->setExpirationIval(10);
    req->start();
    io.run();
    BOOST_CHECK(req->state() == AsyncStreamReq::State::FINISHED);
    BOOST_CHECK_EQUAL(received, bodySize);
    BOOST_CHECK_GT(calls, 1U);
    BOOST_CHECK(valid);
}

BOOST_AUTO_TEST_CASE(limit_truncation_and_callback_failure) {
    for (int scenario = 0; scenario != 3; ++scenario) {
        Server server(
                [&](auto& socket) { send(socket, "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc"); });
        asio::io_service io;
        auto req = AsyncStreamReq::create(
                io, nullptr,
                [&](auto const&, char const*, size_t) {
                    if (scenario == 2) throw runtime_error("callback failure");
                },
                Method::GET, server.url());
        if (scenario == 0) req->setMaxResponseBodySize(5);
        req->setExpirationIval(5);
        req->start();
        io.run();
        if (scenario == 0) {
            BOOST_CHECK(req->state() == AsyncStreamReq::State::BODY_LIMIT_ERROR);
            BOOST_CHECK_EQUAL(req->responseCode(), qhttp::STATUS_OK);
        } else {
            BOOST_CHECK(req->state() == AsyncStreamReq::State::FAILED_RX);
            BOOST_CHECK(!req->errorMessage().empty());
            if (scenario == 2) {
                BOOST_CHECK(req->errorMessage().find("callback failure") != string::npos);
            }
        }
    }
}

BOOST_AUTO_TEST_CASE(chunked_body_limit_and_existing_buffered_request) {
    for (bool streaming : {false, true}) {
        Server server([](auto& socket) {
            send(socket,
                 "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                 "3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n");
        });
        asio::io_service io;
        if (streaming) {
            string received;
            auto req = AsyncStreamReq::create(
                    io, nullptr,
                    [&](auto const&, char const* data, size_t size) { received.append(data, size); },
                    Method::GET, server.url());
            req->setMaxResponseBodySize(5);
            req->setExpirationIval(5);
            req->start();
            io.run();
            BOOST_CHECK(req->state() == AsyncStreamReq::State::BODY_LIMIT_ERROR);
            BOOST_CHECK_EQUAL(req->responseCode(), qhttp::STATUS_OK);
            BOOST_CHECK_LE(received.size(), 5U);
        } else {
            auto req = AsyncReq::create(io, nullptr, Method::GET, server.url());
            req->setExpirationIval(5);
            req->start();
            io.run();
            BOOST_CHECK(req->state() == AsyncReq::State::FINISHED);
            BOOST_CHECK_EQUAL(req->responseCode(), qhttp::STATUS_OK);
            BOOST_CHECK_EQUAL(req->responseBody(), "abcdef");
        }
    }
}

BOOST_AUTO_TEST_CASE(close_delimited_body) {
    Server server([](auto& socket) {
        send(socket, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nclose-delimited");
    });
    asio::io_service io;
    string body;
    auto req = AsyncStreamReq::create(
            io, nullptr, [&](auto const&, char const* data, size_t size) { body.append(data, size); },
            Method::GET, server.url());
    req->setExpirationIval(5);
    req->start();
    io.run();
    BOOST_CHECK(req->state() == AsyncStreamReq::State::FINISHED);
    BOOST_CHECK_EQUAL(body, "close-delimited");
}

BOOST_AUTO_TEST_CASE(cancel_from_data_callback_and_empty_response) {
    for (bool empty : {false, true}) {
        Server server([&](auto& socket) {
            send(socket, empty ? "HTTP/1.1 204 No Content\r\n\r\n"
                               : "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc");
        });
        asio::io_service io;
        size_t calls = 0;
        auto req = AsyncStreamReq::create(
                io, nullptr,
                [&](auto const& request, char const*, size_t) {
                    ++calls;
                    request->cancel();
                },
                Method::GET, server.url());
        req->setExpirationIval(5);
        req->start();
        io.run();
        BOOST_CHECK(req->state() ==
                    (empty ? AsyncStreamReq::State::FINISHED : AsyncStreamReq::State::CANCELLED));
        BOOST_CHECK_EQUAL(calls, empty ? 0U : 1U);
    }
}

BOOST_AUTO_TEST_CASE(request_lifetime_and_cancel_before_start) {
    asio::io_service io;
    weak_ptr<AsyncStreamReq> weak;
    {
        auto req = AsyncStreamReq::create(
                io, nullptr, [](auto const&, char const*, size_t) {}, Method::GET, "http://127.0.0.1:1/");
        weak = req;
    }
    BOOST_CHECK(weak.expired());

    size_t finishes = 0;
    {
        auto req = AsyncStreamReq::create(
                io,
                [&](auto const& completed) {
                    ++finishes;
                    BOOST_CHECK(completed->state() == AsyncStreamReq::State::CANCELLED);
                },
                [](auto const&, char const*, size_t) {}, Method::GET, "http://127.0.0.1:1/");
        weak = req;
        BOOST_CHECK(req->cancel());
        BOOST_CHECK(!req->cancel());
    }
    BOOST_CHECK(!weak.expired());
    io.run();
    BOOST_CHECK_EQUAL(finishes, 1U);
    BOOST_CHECK(weak.expired());
}

BOOST_AUTO_TEST_CASE(completion_releases_callback_captures) {
    struct Owner {
        shared_ptr<AsyncStreamReq> request;
    };
    asio::io_service io;
    auto owner = make_shared<Owner>();
    weak_ptr<Owner> weak = owner;
    owner->request = AsyncStreamReq::create(
            io, [owner](auto const&) {}, [owner](auto const&, char const*, size_t) {}, Method::GET,
            "http://127.0.0.1:1/");
    BOOST_CHECK(owner->request->cancel());
    owner.reset();
    io.run();
    BOOST_CHECK(weak.expired());
}

BOOST_AUTO_TEST_CASE(dynamic_host_and_running_request_lifetime) {
    Server server([](auto& socket) { send(socket, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"); });
    asio::io_service io;
    string body;
    size_t finishes = 0;
    weak_ptr<AsyncStreamReq> weak;
    {
        Url const url(server.url());
        AsyncStreamReq::GetHostPort getHostPort = [url](auto const&) {
            return AsyncStreamReq::HostPort{url.host(), url.port()};
        };
        auto req = AsyncStreamReq::create(
                io,
                [&](auto const& completed) {
                    ++finishes;
                    BOOST_CHECK(completed->state() == AsyncStreamReq::State::FINISHED);
                },
                [&](auto const&, char const* data, size_t size) { body.append(data, size); }, Method::GET,
                getHostPort, url.target());
        weak = req;
        req->setExpirationIval(5);
        req->start();
    }
    BOOST_CHECK(!weak.expired());
    io.run();
    BOOST_CHECK_EQUAL(body, "abc");
    BOOST_CHECK_EQUAL(finishes, 1U);
    BOOST_CHECK(weak.expired());
}
