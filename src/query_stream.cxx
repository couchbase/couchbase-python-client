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

#include "query_stream.hxx"

#include "connection.hxx"
#include "error_contexts.hxx"
#include "exceptions.hxx"
#include "gil_guard.hxx"
#include "pytype_utils.hxx"

#include <core/error_context/query.hxx>
#include <core/query_stream.hxx>
#include <core/tracing/constants.hxx>
#include <couchbase/error_codes.hxx>

#include <utility>

namespace pycbc
{

// A core query stream. Builds its final item the same way the buffered path does.
class query_row_source : public row_source
{
public:
  query_row_source(couchbase::core::query_stream stream, couchbase::core::error_context::query ctx)
    : stream_{ std::move(stream) }
    , ctx_{ std::move(ctx) }
    , started_{ !ctx_.ec }
  {
  }

  void next_rows(std::size_t max_rows, rows_handler&& handler) override
  {
    stream_.next_rows(max_rows, std::move(handler));
  }

  void cancel() override
  {
    stream_.cancel();
  }

  PyObject* build_terminal(std::error_code ec) override;

  std::size_t retries() const override
  {
    return get_cbpp_retries(ctx_);
  }

private:
  couchbase::core::query_stream stream_;
  couchbase::core::error_context::query ctx_;
  // A stream whose dispatch failed has no rows, error details or metadata to read.
  bool started_;
};

// GIL held.
PyObject*
query_row_source::build_terminal(std::error_code ec)
{
  if (ec) {
    auto ctx = ctx_;
    ctx.ec = ec;
    if (started_) {
      couchbase::core::apply_error_details(ctx, stream_.error_details());
    }
    PyObject* error =
      build_exception_from_context(ctx, __FILE__, __LINE__, "Streaming query failed.");
    if (error == nullptr) {
      error = get_exception_as_object("Streaming query failed.", __FILE__, __LINE__);
    }
    return error;
  }

  couchbase::core::operations::query_response resp{};
  resp.ctx = ctx_;
  if (started_) {
    if (auto meta = stream_.meta_data(); meta.has_value()) {
      resp.meta = std::move(meta.value());
    }
    // The signature arrives in the preamble, so the trailer's metadata does not carry it.
    if (!resp.meta.signature.has_value()) {
      resp.meta.signature = stream_.signature();
    }
  }
  PyObject* result = Connection::build_stream_end_result_obj(resp);
  if (result == nullptr) {
    result = get_exception_as_object("Failed to create stream end result.", __FILE__, __LINE__);
  }
  return result;
}

query_stream_bridge::query_stream_bridge(
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> wrapper_span)
  : wrapper_span_{ std::move(wrapper_span) }
{
}

query_stream_bridge::~query_stream_bridge()
{
  // The last owner can be an IO thread's next_rows capture, which holds no GIL.
  if (source_ != nullptr && !done_) {
    source_->cancel();
  }
  if (callback_ != nullptr || pending_ != nullptr) {
    gil_acquire_guard gil;
    Py_XDECREF(callback_);
    Py_XDECREF(pending_);
  }
}

void
query_stream_bridge::set_owner(PyObject* owner)
{
  const std::scoped_lock lock{ mutex_ };
  owner_ = owner;
}

void
query_stream_bridge::clear_owner()
{
  const std::scoped_lock lock{ mutex_ };
  owner_ = nullptr;
}

void
query_stream_bridge::attach(std::shared_ptr<row_source> source, std::error_code ec)
{
  gil_acquire_guard gil;
  PyObject* callback = nullptr;
  PyObject* item = nullptr;
  bool failed = false;
  std::shared_ptr<row_source> orphan;
  std::shared_ptr<row_source> to_pull;
  PyObject* owner = nullptr;
  // Built before mutex_ is taken, since building can run GC; dropped below if a cancel came first.
  PyObject* built = ec ? source->build_terminal(ec) : nullptr;
  PyObject* head = ec ? nullptr : source->build_head();
  if (head == nullptr && PyErr_Occurred() != nullptr) {
    // A head that failed to build (out of memory) reads as no head; the rows are still good.
    PyErr_Clear();
  }
  {
    const std::scoped_lock lock{ mutex_ };
    retries_ = source->retries();
    if (done_) {
      // Cancelled before the core answered.
      if (!ec) {
        orphan = std::move(source);
      }
    } else if (ec) {
      done_ = true;
      failed = true;
      item = std::exchange(built, nullptr);
      callback = std::exchange(callback_, nullptr);
      if (callback == nullptr) {
        pending_ = std::exchange(item, nullptr);
      }
    } else {
      source_ = std::move(source);
      attached_ = true;
      owner = owner_;
      // Start reading ahead now, whether or not a row has been requested yet.
      to_pull = claim_pull_locked();
    }
  }
  // The handle owns the head, as it owns core_span. The GIL is held, so the handle cannot go away
  // meanwhile.
  if (owner != nullptr && head != nullptr) {
    auto* handle = reinterpret_cast<pycbc_query_stream*>(owner);
    std::swap(handle->head, head);
  }
  ready_.notify_all();
  Py_XDECREF(built);
  Py_XDECREF(head);
  if (orphan != nullptr) {
    gil_release_guard no_gil;
    orphan->cancel();
  }
  if (failed) {
    finish_span();
  }
  if (callback != nullptr) {
    deliver(callback, item);
  }
  if (to_pull != nullptr) {
    gil_release_guard no_gil;
    pull(std::move(to_pull));
  }
}

bool
query_stream_bridge::request_row(PyObject* callback)
{
  PyObject* item = nullptr;
  std::optional<std::string> row;
  std::shared_ptr<row_source> terminal;
  std::error_code terminal_ec;
  bool answered = true;
  std::shared_ptr<row_source> to_pull;
  {
    const std::scoped_lock lock{ mutex_ };
    if (callback_ != nullptr || taking_) {
      PyErr_SetString(PyExc_RuntimeError, "A row has already been requested from this stream.");
      return false;
    }
    if (pending_ != nullptr) {
      item = std::exchange(pending_, nullptr);
    } else if (done_) {
      item = Py_NewRef(Py_None);
    } else if (!rows_.empty()) {
      row = std::move(rows_.front());
      rows_.pop_front();
      rows_bytes_ -= row->size();
      to_pull = claim_pull_locked();
    } else if (ended_) {
      terminal = claim_terminal_locked(terminal_ec);
    } else {
      callback_ = Py_NewRef(callback);
      answered = false;
      to_pull = claim_pull_locked();
    }
  }
  if (to_pull != nullptr) {
    gil_release_guard no_gil;
    pull(std::move(to_pull));
  }
  if (terminal != nullptr) {
    item = terminal->build_terminal(terminal_ec);
    finish_span();
  }
  if (row.has_value()) {
    item = row_to_bytes(row.value());
  }
  if (answered) {
    deliver(Py_NewRef(callback), item);
  }
  return true;
}

PyObject*
query_stream_bridge::take_rows(std::chrono::microseconds timeout)
{
  std::deque<std::string> rows;
  PyObject* item = nullptr;
  std::shared_ptr<row_source> terminal;
  std::error_code terminal_ec;
  bool answered = true;
  std::shared_ptr<row_source> to_pull;
  {
    std::unique_lock lock{ mutex_ };
    if (callback_ != nullptr || taking_) {
      PyErr_SetString(PyExc_RuntimeError, "A row has already been requested from this stream.");
      return nullptr;
    }
    if (!has_item_locked()) {
      taking_ = true;
      to_pull = claim_pull_locked();
      lock.unlock();
      {
        // mutex_ is released before the GIL is taken back, to keep the lock order.
        gil_release_guard no_gil;
        if (to_pull != nullptr) {
          pull(std::move(to_pull));
          to_pull.reset();
        }
        lock.lock();
        ready_.wait_for(lock, timeout, [this] {
          return has_item_locked();
        });
        lock.unlock();
      }
      lock.lock();
      taking_ = false;
    }
    if (!rows_.empty()) {
      rows.swap(rows_);
      rows_bytes_ = 0;
      to_pull = claim_pull_locked();
    } else if (pending_ != nullptr) {
      item = std::exchange(pending_, nullptr);
    } else if (done_) {
      item = Py_NewRef(Py_None);
    } else if (ended_) {
      terminal = claim_terminal_locked(terminal_ec);
    } else {
      answered = false;
    }
  }
  if (to_pull != nullptr) {
    gil_release_guard no_gil;
    pull(std::move(to_pull));
  }
  if (terminal != nullptr) {
    item = terminal->build_terminal(terminal_ec);
    finish_span();
  }
  if (!answered) {
    Py_RETURN_NONE;
  }

  PyObject* batch = PyList_New(rows.empty() ? 1 : static_cast<Py_ssize_t>(rows.size()));
  if (batch == nullptr) {
    Py_XDECREF(item);
    return nullptr;
  }
  if (rows.empty()) {
    if (PyList_SetItem(batch, 0, item != nullptr ? item : Py_NewRef(Py_None)) != 0) {
      Py_DECREF(batch);
      return nullptr;
    }
    return batch;
  }
  Py_ssize_t idx = 0;
  for (const auto& row : rows) {
    PyObject* row_item = row_to_bytes(row);
    if (row_item == nullptr || PyList_SetItem(batch, idx++, row_item) != 0) {
      Py_DECREF(batch);
      return nullptr;
    }
  }
  return batch;
}

// mutex_ held.
bool
query_stream_bridge::has_item_locked() const
{
  return !rows_.empty() || pending_ != nullptr || ended_ || done_;
}

void
query_stream_bridge::cancel(std::error_code reason)
{
  // Built first, so a reader that is not waiting finds the reason as soon as it finds done_.
  PyObject* item =
    reason ? build_exception(reason, __FILE__, __LINE__, "The query stream was cancelled.")
           : Py_NewRef(Py_None);
  PyObject* callback = nullptr;
  // Released after mutex_ is: a decref can free an object whose dealloc re-enters this bridge.
  PyObject* replaced = nullptr;
  bool already_done = false;
  std::shared_ptr<row_source> source;
  {
    const std::scoped_lock lock{ mutex_ };
    already_done = done_;
    if (!already_done) {
      done_ = true;
      callback = std::exchange(callback_, nullptr);
      source = std::exchange(source_, nullptr);
      rows_.clear();
      rows_bytes_ = 0;
      if (callback == nullptr && reason) {
        replaced = std::exchange(pending_, std::exchange(item, nullptr));
      }
    }
  }
  Py_XDECREF(replaced);
  if (already_done) {
    Py_XDECREF(item);
    return;
  }
  ready_.notify_all();
  if (source != nullptr) {
    gil_release_guard no_gil;
    source->cancel();
  }
  finish_span();
  if (callback != nullptr) {
    deliver(callback, item);
  } else {
    Py_XDECREF(item);
  }
}

// mutex_ held. One pull at a time, and none unless the read-ahead has room for a full one.
std::shared_ptr<row_source>
query_stream_bridge::claim_pull_locked()
{
  if (!attached_ || in_flight_ || ended_ || done_ || source_ == nullptr) {
    return nullptr;
  }
  if (rows_.size() + rows_per_pull > max_read_ahead_rows || rows_bytes_ >= max_read_ahead_bytes) {
    return nullptr;
  }
  in_flight_ = true;
  return source_;
}

// GIL not held. The handler may run on this thread before next_rows returns.
void
query_stream_bridge::pull(std::shared_ptr<row_source> source)
{
  source->next_rows(rows_per_pull,
                    [self = shared_from_this()](std::vector<std::string> rows, std::error_code ec) {
                      self->on_rows(std::move(rows), ec);
                    });
}

// GIL not held. No rows means the end. A waiting reader gets the first row; the rest, and every row
// when no reader waits, are buffered without taking the GIL.
void
query_stream_bridge::on_rows(std::vector<std::string> rows, std::error_code ec)
{
  std::shared_ptr<row_source> to_pull;
  PyObject* callback = nullptr;
  {
    const std::scoped_lock lock{ mutex_ };
    in_flight_ = false;
    if (done_) {
      // Cancelled while the row was pending; the callback already had None.
      return;
    }
    // Taken now, so a row the next pull returns inline is buffered rather than delivered.
    callback = std::exchange(callback_, nullptr);
    if (rows.empty()) {
      ended_ = true;
      end_ec_ = ec;
    } else {
      for (std::size_t i = callback != nullptr ? 1 : 0; i < rows.size(); ++i) {
        rows_bytes_ += rows[i].size();
        rows_.push_back(std::move(rows[i]));
      }
      to_pull = claim_pull_locked();
    }
  }
  // Pulled before the GIL handoff, so the core reads on while the reader takes this row.
  // Outside the lock: next_rows may call back into on_rows on this thread.
  if (callback == nullptr) {
    // A sync reader waits in take_rows, so this thread never needs the GIL for it.
    ready_.notify_all();
  }
  if (to_pull != nullptr) {
    pull(std::move(to_pull));
  }
  if (callback == nullptr) {
    return;
  }

  gil_acquire_guard gil;
  PyObject* item = nullptr;
  std::shared_ptr<row_source> terminal;
  std::error_code terminal_ec;
  if (!rows.empty()) {
    item = row_to_bytes(rows.front());
  } else {
    const std::scoped_lock lock{ mutex_ };
    if (done_) {
      // Cancelled after the callback was taken; cancel left its reason pending, if any.
      item = pending_ != nullptr ? std::exchange(pending_, nullptr) : Py_NewRef(Py_None);
    } else {
      terminal = claim_terminal_locked(terminal_ec);
    }
  }
  if (terminal != nullptr) {
    item = terminal->build_terminal(terminal_ec);
    finish_span();
  }
  deliver(callback, item);
}

// mutex_ held. The caller builds the terminal from the returned source once the lock is released.
std::shared_ptr<row_source>
query_stream_bridge::claim_terminal_locked(std::error_code& ec)
{
  done_ = true;
  ec = end_ec_;
  return std::exchange(source_, nullptr);
}

// GIL held. A failed conversion becomes the error the reader sees.
PyObject*
query_stream_bridge::row_to_bytes(const std::string& row)
{
  PyObject* item = PyBytes_FromStringAndSize(row.data(), static_cast<Py_ssize_t>(row.size()));
  if (item == nullptr) {
    item = get_exception_as_object("Failed to convert query row.", __FILE__, __LINE__);
  }
  return item;
}

// GIL held. Ends the span once and hands it to the Python handle.
void
query_stream_bridge::finish_span()
{
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> span;
  PyObject* owner = nullptr;
  std::size_t retries = 0;
  {
    const std::scoped_lock lock{ mutex_ };
    if (span_finished_) {
      return;
    }
    span_finished_ = true;
    span = wrapper_span_;
    owner = owner_;
    retries = retries_;
  }
  if (span == nullptr) {
    return;
  }
  if (retries > 0) {
    span->add_tag("retries", retries);
  }
  span->end();
  if (owner == nullptr) {
    return;
  }
  PyObject* core_span = cbpp_wrapper_span_to_py(span);
  if (core_span == nullptr) {
    PyErr_Clear();
    return;
  }
  auto* handle = reinterpret_cast<pycbc_query_stream*>(owner);
  PyObject* old = handle->core_span;
  handle->core_span = core_span;
  Py_XDECREF(old);
}

// GIL held. Steals both references.
void
query_stream_bridge::deliver(PyObject* callback, PyObject* item)
{
  if (item == nullptr) {
    item = Py_NewRef(Py_None);
  }
  PyObject* result = PyObject_CallFunctionObjArgs(callback, item, nullptr);
  if (result == nullptr) {
    // Nothing else observes an exception raised on this thread.
    PyErr_WriteUnraisable(callback);
  }
  Py_XDECREF(result);
  Py_DECREF(item);
  Py_DECREF(callback);
}

// ======================================================================
// pycbc_query_stream type implementation
// ======================================================================

static PyObject*
pycbc_query_stream__new__(PyTypeObject* type, PyObject* args, PyObject* kwargs)
{
  auto* self = reinterpret_cast<pycbc_query_stream*>(PyType_GenericAlloc(type, 0));
  if (self != nullptr) {
    new (&self->bridge) std::shared_ptr<query_stream_bridge>();
    self->core_span = Py_NewRef(Py_None);
    self->head = Py_NewRef(Py_None);
  }
  return reinterpret_cast<PyObject*>(self);
}

static void
pycbc_query_stream__dealloc__(pycbc_query_stream* self)
{
  if (self->bridge) {
    self->bridge->clear_owner();
    self->bridge->cancel();
    self->bridge.reset();
  }
  Py_XDECREF(self->core_span);
  Py_XDECREF(self->head);
  free_heap_type_instance(reinterpret_cast<PyObject*>(self));
}

static PyObject*
pycbc_query_stream__request_row__(pycbc_query_stream* self, PyObject* callback)
{
  if (PyCallable_Check(callback) == 0) {
    return raise_invalid_argument("callback must be callable", __FILE__, __LINE__);
  }
  if (!self->bridge) {
    PyErr_SetString(PyExc_RuntimeError, "The query stream was not started.");
    return nullptr;
  }
  if (!self->bridge->request_row(callback)) {
    return nullptr;
  }
  Py_RETURN_NONE;
}

static PyObject*
pycbc_query_stream__take_rows__(pycbc_query_stream* self, PyObject* timeout)
{
  const double seconds = PyFloat_AsDouble(timeout);
  if (seconds == -1.0 && PyErr_Occurred()) {
    return nullptr;
  }
  if (seconds < 0) {
    return raise_invalid_argument("timeout must not be negative", __FILE__, __LINE__);
  }
  if (!self->bridge) {
    PyErr_SetString(PyExc_RuntimeError, "The query stream was not started.");
    return nullptr;
  }
  // Held across the wait, in case the handle is released by another thread meanwhile.
  auto bridge = self->bridge;
  return bridge->take_rows(
    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::duration<double>(seconds)));
}

static PyObject*
pycbc_query_stream__cancel__(pycbc_query_stream* self, PyObject* args)
{
  if (self->bridge) {
    self->bridge->cancel();
  }
  Py_RETURN_NONE;
}

static PyMemberDef pycbc_query_stream_members[] = {
  { "core_span",
    Py_T_OBJECT_EX,
    offsetof(pycbc_query_stream, core_span),
    Py_READONLY,
    PyDoc_STR("The stream's core span, once the stream has ended.") },
  { "head",
    Py_T_OBJECT_EX,
    offsetof(pycbc_query_stream, head),
    Py_READONLY,
    PyDoc_STR("What the response said before its rows, once the stream has started; else None.") },
  { nullptr }
};

static PyMethodDef pycbc_query_stream_methods[] = {
  { "request_row",
    (PyCFunction)pycbc_query_stream__request_row__,
    METH_O,
    PyDoc_STR("Ask for the next item; the callback is called with it, possibly before returning") },
  { "take_rows",
    (PyCFunction)pycbc_query_stream__take_rows__,
    METH_O,
    PyDoc_STR("Take the rows read ahead, waiting up to timeout seconds; None if none arrived") },
  { "cancel",
    (PyCFunction)pycbc_query_stream__cancel__,
    METH_NOARGS,
    PyDoc_STR("Cancel the stream; a waiting callback is called with None") },
  { nullptr }
};

static PyType_Slot pycbc_query_stream_slots[] = {
  { Py_tp_new, (void*)pycbc_query_stream__new__ },
  { Py_tp_dealloc, (void*)pycbc_query_stream__dealloc__ },
  { Py_tp_methods, (void*)pycbc_query_stream_methods },
  { Py_tp_members, (void*)pycbc_query_stream_members },
  { Py_tp_doc, (void*)PyDoc_STR("pycbc query stream") },
  { 0, nullptr }
};

static PyType_Spec pycbc_query_stream_spec = { "pycbc_core.pycbc_query_stream",
                                               sizeof(pycbc_query_stream),
                                               0,
                                               Py_TPFLAGS_DEFAULT,
                                               pycbc_query_stream_slots };

static PyObject* pycbc_query_stream_type_obj = nullptr;

pycbc_query_stream*
create_pycbc_query_stream(std::shared_ptr<query_stream_bridge> bridge)
{
  PyObject* obj = PyObject_CallObject(pycbc_query_stream_type_obj, nullptr);
  if (obj == nullptr) {
    return nullptr;
  }
  auto* handle = reinterpret_cast<pycbc_query_stream*>(obj);
  handle->bridge = std::move(bridge);
  handle->bridge->set_owner(obj);
  return handle;
}

int
add_query_stream_type(PyObject* module)
{
  pycbc_query_stream_type_obj = PyType_FromSpec(&pycbc_query_stream_spec);
  if (pycbc_query_stream_type_obj == nullptr) {
    return -1;
  }
  return PyModule_AddType(module, reinterpret_cast<PyTypeObject*>(pycbc_query_stream_type_obj));
}

// ======================================================================
// Connection: dispatch and close
// ======================================================================

PyObject*
Connection::execute_query_stream_op(PyObject* kwargs)
{
  std::string span_name;
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> wrapper_span;
  extract_field(kwargs, "wrapper_span_name", span_name);
  if (!span_name.empty()) {
    wrapper_span = std::make_shared<couchbase::core::tracing::wrapper_sdk_span>(span_name);
  }

  try {
    auto req = py_to_cbpp<couchbase::core::operations::query_request>(kwargs, wrapper_span);
    if (PyErr_Occurred()) {
      return nullptr;
    }
    if (!req.adhoc) {
      // The core streams adhoc queries only; a prepared query takes the buffered path.
      return raise_invalid_argument("A prepared query cannot be streamed.", __FILE__, __LINE__);
    }

    // TODO(PYCBC-1746): Delete w/ removal of legacy tracing logic
    if (wrapper_span == nullptr) {
      add_cluster_labels(req);
    } else {
      auto cluster_labels = get_cluster_labels();
      if (cluster_labels.first.has_value()) {
        wrapper_span->add_tag("cluster_name", cluster_labels.first.value());
      }
      if (cluster_labels.second.has_value()) {
        wrapper_span->add_tag("cluster_uuid", cluster_labels.second.value());
      }
    }

    auto bridge = std::make_shared<query_stream_bridge>(wrapper_span);
    pycbc_query_stream* handle = create_pycbc_query_stream(bridge);
    if (handle == nullptr) {
      return nullptr;
    }
    track_query_stream(bridge);

    {
      gil_release_guard no_gil;
      cluster_.query_stream(
        std::move(req),
        [bridge](couchbase::core::query_stream stream, couchbase::core::error_context::query ctx) {
          const auto ec = ctx.ec;
          bridge->attach(std::make_shared<query_row_source>(std::move(stream), std::move(ctx)), ec);
        });
    }
    return reinterpret_cast<PyObject*>(handle);
  } catch (const std::exception& e) {
    set_runtime_error_if_unset(e.what());
    return nullptr;
  }
}

void
Connection::track_query_stream(const std::shared_ptr<query_stream_bridge>& bridge)
{
  const std::scoped_lock lock{ query_streams_mutex_ };
  query_streams_.remove_if([](const auto& weak) {
    return weak.expired();
  });
  query_streams_.emplace_back(bridge);
}

// GIL held. Nothing may reach the IO context after close starts, so open streams end first.
void
Connection::cancel_query_streams()
{
  std::list<std::weak_ptr<query_stream_bridge>> streams;
  {
    const std::scoped_lock lock{ query_streams_mutex_ };
    streams.swap(query_streams_);
  }
  for (const auto& weak : streams) {
    if (auto bridge = weak.lock(); bridge) {
      bridge->cancel(couchbase::errc::common::request_canceled);
    }
  }
}

} // namespace pycbc
