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
#include "cpp_core_types_autogen.hxx"
#include "gil_guard.hxx"
#include "pytocbpp_defs.hxx"
#include "pytype_utils.hxx"
#include <chrono>
#include <condition_variable>
#include <core/logger/logger.hxx>
#include <core/range_scan_options.hxx>
#include <core/range_scan_orchestrator_options.hxx>
#include <core/scan_result.hxx>
#include <memory>
#include <mutex>
#include <queue>
#include <system_error>
#include <variant>

namespace pycbc
{

// ======================================================================
// rows_queue - Thread-safe queue for streaming results
// ======================================================================
// Generic queue template for streaming operations (query, analytics, replicas, etc.)
// Holds result objects that are yielded one-by-one via Python iterator protocol
//
// Note: The timeout in get() logs a message but does NOT actually timeout.
// This matches the reference implementation behavior - we wait indefinitely
// for C++ core results to ensure we always get proper error details.
// ======================================================================
template<class T>
class rows_queue
{
public:
  rows_queue()
    : rows_()
    , mut_()
    , cv_()
    , cancelled_(false)
  {
  }

  ~rows_queue()
  {
    // The last shared_ptr owner can be a core IO thread's completion-callback capture
    // (see connection.hxx's streaming row_callback), which may hold no Python thread
    // state at all, so the DECREFs below can't assume the GIL is already held.
    pycbc::gil_acquire_guard gil;

    // Clean up any remaining PyObject* references in the queue
    std::lock_guard<std::mutex> lock(mut_);
    while (!rows_.empty()) {
      T item = rows_.front();
      rows_.pop();
      Py_XDECREF(item); // XDECREF handles NULL safely
    }
  }

  void put(T row)
  {
    std::lock_guard<std::mutex> lock(mut_);
    rows_.push(row);
    cv_.notify_one();
  }

  // Unblock a waiting get(): once cancelled, get() stops waiting for new rows and returns a
  // null sentinel as soon as the queue drains.  Used to release a streaming iterator's worker
  // thread when the operation is cancelled/errored, rather than waiting for the entire
  // server-side operation to complete.  Already-queued rows are still drained first.
  void cancel()
  {
    std::lock_guard<std::mutex> lock(mut_);
    cancelled_ = true;
    cv_.notify_all();
  }

  bool is_cancelled()
  {
    std::lock_guard<std::mutex> lock(mut_);
    return cancelled_;
  }

  T get(std::chrono::milliseconds timeout_ms)
  {
    std::unique_lock<std::mutex> lock(mut_);

    while (rows_.empty()) {
      if (cancelled_) {
        // Cancelled with no rows remaining: stop waiting and signal end-of-iteration
        // (a null PyObject* surfaces as StopIteration to the Python iterator).
        return nullptr;
      }
      if (cv_.wait_for(lock, timeout_ms) == std::cv_status::timeout) {
        // This timeout (e.g. timeout_ms) is the same timeout we pass to the C++ core.
        // If we timeout on the Python side this means:
        //   - Edge case where the C++ core is about to timeout. We want to use the C++ core error
        //   details,
        //     so wait a little longer to get the C++ core timeout.
        //   - The result set is large and since we don't have streaming support yet, we have to
        //   wait for
        //     the entire result set to be returned. Again we should wait until we get the results.
        // Instead of trying to do some tricky error handling we instead wait for the
        // C++ core results and log a message that can provide insight to users about the SDK
        // behavior.

        CB_LOG_DEBUG(
          "PYCBC: No results received from C++ core after {}ms. Continue to wait for results.",
          timeout_ms.count());

        // get() runs with the GIL released, and we never return to Python while waiting, so
        // SIGINT can't be delivered. Briefly reacquire the GIL to check for a pending signal;
        // a caught signal returns nullptr with KeyboardInterrupt set for the iterator to raise.
        lock.unlock();
        PyGILState_STATE gil_state = PyGILState_Ensure();
        int signal = PyErr_CheckSignals();
        PyGILState_Release(gil_state);
        lock.lock();
        if (signal < 0) {
          return nullptr; // KeyboardInterrupt (or other signal exception) now set
        }
      }
    }

    auto row = rows_.front();
    rows_.pop();
    return row;
  }

  int size()
  {
    std::lock_guard<std::mutex> lock(mut_);
    return static_cast<int>(rows_.size());
  }

private:
  std::queue<T> rows_;
  std::mutex mut_;
  std::condition_variable cv_;
  bool cancelled_;
};

struct pycbc_result {
  PyObject_HEAD PyObject* raw_result;
  PyObject* core_span;  // For tracing support
  PyObject* start_time; // For metrics support
  PyObject* end_time;   // For metrics support
  // Kept off raw_result, whose keys are document keys and so can be any string.
  PyObject* multi_resp_all_okay;
};

PyObject*
create_pycbc_result(PyObject* raw_result_dict = nullptr);

struct pycbc_streamed_result {
  PyObject_HEAD std::error_code ec;
  std::shared_ptr<rows_queue<PyObject*>> rows;
  std::chrono::milliseconds timeout_ms{};
  PyObject* core_span;  // For tracing support
  PyObject* start_time; // For metrics support
  PyObject* end_time;   // For metrics support
};

pycbc_streamed_result*
create_pycbc_streamed_result(std::chrono::milliseconds timeout_ms);

struct pycbc_scan_iterator {
  PyObject_HEAD std::shared_ptr<couchbase::core::scan_result> scan_result;
  std::shared_ptr<couchbase::core::range_scan_span_tracker> span_tracker;
};

pycbc_scan_iterator*
create_pycbc_scan_iterator(
  couchbase::core::scan_result result,
  std::shared_ptr<couchbase::core::range_scan_span_tracker> span_tracker = nullptr);

using range_scan_type = std::variant<std::monostate,
                                     couchbase::core::range_scan,
                                     couchbase::core::prefix_scan,
                                     couchbase::core::sampling_scan>;

struct range_scan_tracing {
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> span;
  std::shared_ptr<couchbase::core::range_scan_span_tracker> tracker;
};

range_scan_tracing
create_range_scan_tracing(
  const range_scan_type& scan_type,
  bool ids_only,
  std::size_t num_partitions,
  const std::pair<std::optional<std::string>, std::optional<std::string>>& cluster_labels,
  PyObject* span_callback);

int
add_result_objects(PyObject* module);

} // namespace pycbc
