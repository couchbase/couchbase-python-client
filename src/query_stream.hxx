/*
 *   Copyright 2016-2026. Couchbase, Inc.
 *   All Rights Reserved.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#pragma once

#include "Python.h"

#include <core/tracing/wrapper_sdk_tracer.hxx>
#include <core/utils/movable_function.hxx>

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

namespace pycbc
{

// One core row stream as the bridge reads it, with the context its dispatch delivered.
class row_source
{
public:
  using rows_handler =
    couchbase::core::utils::movable_function<void(std::vector<std::string>, std::error_code)>;

  virtual ~row_source() = default;

  // GIL not held. As the core's next_rows; the handler may run before this returns.
  virtual void next_rows(std::size_t max_rows, rows_handler&& handler) = 0;
  // GIL not held.
  virtual void cancel() = 0;
  // GIL held. The error for ec, or the result holding the final metadata if ec is clear.
  virtual PyObject* build_terminal(std::error_code ec) = 0;
  // GIL held. What the response said before its rows, read once the stream has started; nullptr
  // for a source with nothing there.
  virtual PyObject* build_head()
  {
    return nullptr;
  }
  virtual std::size_t retries() const = 0;
};

// Hands the rows of a core row stream to Python, one per callback or in batches from take_rows.
// An item is bytes (a row), a pycbc_exception (failed), a pycbc_result holding the metadata
// (succeeded) or None (cancelled). Lock order is the GIL, then mutex_.
// Rows are read ahead up to the caps below, so most requests are answered without a wait.
class query_stream_bridge : public std::enable_shared_from_this<query_stream_bridge>
{
public:
  explicit query_stream_bridge(
    std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> wrapper_span);
  ~query_stream_bridge();

  query_stream_bridge(const query_stream_bridge&) = delete;
  query_stream_bridge& operator=(const query_stream_bridge&) = delete;

  // The Python handle whose core_span is set when the stream ends. Borrowed; GIL held.
  void set_owner(PyObject* owner);
  void clear_owner();

  // The core's dispatch callback, on an IO thread without the GIL. ec is the dispatch error.
  void attach(std::shared_ptr<row_source> source, std::error_code ec);

  // Asks for the next item; callback may run before this returns. GIL held.
  // Returns false with a Python error set if an item is already requested.
  bool request_row(PyObject* callback);

  // Takes every row read ahead, waiting up to timeout without the GIL if there are none. GIL held.
  // Returns a list of rows, a list of the one terminal item, or None if the wait timed out.
  PyObject* take_rows(std::chrono::microseconds timeout);

  // Stops the stream. A waiting callback gets None, or the error for reason if one is given. GIL
  // held.
  void cancel(std::error_code reason = {});

private:
  // Up to this many rows a core pull, so the core is not scheduled once per row.
  static constexpr std::size_t rows_per_pull = 16;
  // Room for several pulls, so the core keeps reading while a fast reader drains the rows.
  static constexpr std::size_t max_read_ahead_rows = 256;
  static constexpr std::size_t max_read_ahead_bytes = 1024 * 1024;

  // mutex_ held. Claims the next pull if the read-ahead has room for all the rows it can return.
  std::shared_ptr<row_source> claim_pull_locked();
  // GIL not held.
  void pull(std::shared_ptr<row_source> source);
  void on_rows(std::vector<std::string> rows, std::error_code ec);
  // mutex_ held. Whether take_rows has something to return.
  bool has_item_locked() const;
  // mutex_ held. Marks the stream done and hands back its source and result, so the terminal item
  // is built after the lock is released: building can run GC, which can re-enter this bridge.
  std::shared_ptr<row_source> claim_terminal_locked(std::error_code& ec);
  void finish_span();
  static PyObject* row_to_bytes(const std::string& row);
  static void deliver(PyObject* callback, PyObject* item);

  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> wrapper_span_;
  std::mutex mutex_;
  // Signalled on every change take_rows waits for.
  std::condition_variable ready_;
  std::shared_ptr<row_source> source_;
  std::size_t retries_{ 0 };
  PyObject* owner_{ nullptr };
  PyObject* callback_{ nullptr };
  // A terminal item that arrived with no callback waiting: a dispatch error or a cancel reason.
  PyObject* pending_{ nullptr };
  std::deque<std::string> rows_;
  std::size_t rows_bytes_{ 0 };
  // The core has reported the end; end_ec_ is its result, delivered once rows_ drains.
  bool ended_{ false };
  std::error_code end_ec_{};
  bool attached_{ false };
  bool in_flight_{ false };
  bool taking_{ false };
  bool done_{ false };
  bool span_finished_{ false };
};

struct pycbc_query_stream {
  PyObject_HEAD std::shared_ptr<query_stream_bridge> bridge;
  PyObject* core_span;
  // What the source said before its rows, set at attach; None until then or if it said nothing.
  PyObject* head;
};

pycbc_query_stream*
create_pycbc_query_stream(std::shared_ptr<query_stream_bridge> bridge);

int
add_query_stream_type(PyObject* module);

} // namespace pycbc
