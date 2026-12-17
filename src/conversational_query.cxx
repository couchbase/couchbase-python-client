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

#include "connection.hxx"
#include "error_contexts.hxx"
#include "query_stream.hxx"
#include <core/conversational_query/stream.hxx>
#include <core/conversational_query/types.hxx>

namespace pycbc
{
namespace
{
namespace cq = couchbase::core::conversational_query;

// The server's own message, when it sent one, says more than the generic text.
auto
error_message(const couchbase::core::error_context::conversational_query& ctx) -> const char*
{
  return ctx.base.first_error_message.empty() ? "Conversational query failed"
                                              : ctx.base.first_error_message.c_str();
}

auto
wrapper_span_from_py(PyObject* kwargs)
  -> std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span>
{
  std::string span_name;
  extract_field(kwargs, "wrapper_span_name", span_name);
  if (span_name.empty()) {
    return nullptr;
  }
  return std::make_shared<couchbase::core::tracing::wrapper_sdk_span>(span_name);
}

// The generated converter reads everything but the parent span. Conversational Query has no
// legacy tracing, so the parent span is the wrapper span or none.
template<typename Request>
auto
request_from_py(PyObject* kwargs,
                const std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span>& wrapper_span)
  -> Request
{
  auto request = py_to_cbpp<Request>(kwargs);
  request.controls.parent_span = wrapper_span;
  return request;
}

// The rows of a one-shot query or an ask. The head is the fields Query sent before the rows, which
// hold the generated statement; the core hands the stream over when the first row starts, or at the
// end of a response without rows, so that is when it is known. The final item is
// {metadata, response_fields}.
class cq_row_source : public row_source
{
public:
  cq_row_source(cq::stream stream, couchbase::core::error_context::conversational_query ctx)
    : stream_{ std::move(stream) }
    , ctx_{ std::move(ctx) }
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

  PyObject* build_head() override
  {
    return cbpp_to_py(stream_.fields());
  }

  PyObject* build_terminal(std::error_code ec) override
  {
    if (ec) {
      // A stream whose dispatch failed is empty, so its context is the dispatch's.
      auto ctx = ctx_.base.ec ? ctx_ : stream_.context();
      ctx.base.ec = ec;
      const char* message = error_message(ctx);
      PyObject* error = build_exception_from_context(ctx, __FILE__, __LINE__, message);
      return error != nullptr ? error : get_exception_as_object(message, __FILE__, __LINE__);
    }
    PyObject* result = nullptr;
    if (PyObject* final_dict = PyDict_New(); final_dict != nullptr) {
      add_field(final_dict,
                "metadata",
                cbpp_to_py(stream_.meta_data().value_or(
                  couchbase::core::operations::query_response::query_meta_data{})));
      add_field(final_dict, "response_fields", cbpp_to_py(stream_.fields()));
      result = create_pycbc_result(final_dict);
      Py_DECREF(final_dict);
    }
    return result != nullptr
             ? result
             : get_exception_as_object("Failed to create stream end result.", __FILE__, __LINE__);
  }

  std::size_t retries() const override
  {
    return get_cbpp_retries(ctx_.base);
  }

private:
  cq::stream stream_;
  couchbase::core::error_context::conversational_query ctx_;
};

// {next_handle, meta, fields}, plus the error when the operation failed. The result is returned
// either way, since the next handle must be adopted even on error (RFC 86 routing). Null if it
// could not be built, so a failed operation never comes back without its error.
auto
lifecycle_result_to_py(const cq::lifecycle_result& result) -> PyObject*
{
  PyObject* result_dict = cbpp_to_py(result);
  if (result_dict == nullptr) {
    return nullptr;
  }
  if (result.ctx.base.ec) {
    const char* message = error_message(result.ctx);
    PyObject* error = build_exception_from_context(result.ctx, __FILE__, __LINE__, message);
    if (error == nullptr) {
      error = build_pycbc_exception_from_python_exc(message, __FILE__, __LINE__);
    }
    if (add_field(result_dict, "error", error) < 0) {
      Py_DECREF(result_dict);
      return nullptr;
    }
  }
  PyObject* pyObj_result = create_pycbc_result(result_dict);
  Py_DECREF(result_dict);
  return pyObj_result;
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::one_shot_request request, Handler&& handler)
{
  cluster.conversational_query(std::move(request), std::forward<Handler>(handler));
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::ask_request request, Handler&& handler)
{
  cluster.conversational_query_ask(std::move(request), std::forward<Handler>(handler));
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::begin_chat_request request, Handler&& handler)
{
  cluster.conversational_query_begin_chat(std::move(request), std::forward<Handler>(handler));
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::pause_request request, Handler&& handler)
{
  cluster.conversational_query_pause(std::move(request), std::forward<Handler>(handler));
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::resume_request request, Handler&& handler)
{
  cluster.conversational_query_resume(std::move(request), std::forward<Handler>(handler));
}

template<typename Handler>
void
submit(const couchbase::core::cluster& cluster, cq::end_request request, Handler&& handler)
{
  cluster.conversational_query_end(std::move(request), std::forward<Handler>(handler));
}
} // namespace

// A one-shot query or an ask: a pycbc_query_stream over its rows, as execute_query_stream_op.
template<typename Request>
PyObject*
Connection::cq_row_stream(PyObject* kwargs)
{
  pycbc_query_stream* stream_handle = nullptr;
  try {
    auto wrapper_span = wrapper_span_from_py(kwargs);
    auto request = request_from_py<Request>(kwargs, wrapper_span);
    if (PyErr_Occurred()) {
      return nullptr;
    }
    if (wrapper_span != nullptr) {
      auto cluster_labels = get_cluster_labels();
      if (cluster_labels.first.has_value()) {
        wrapper_span->add_tag("cluster_name", cluster_labels.first.value());
      }
      if (cluster_labels.second.has_value()) {
        wrapper_span->add_tag("cluster_uuid", cluster_labels.second.value());
      }
    }

    auto bridge = std::make_shared<query_stream_bridge>(wrapper_span);
    stream_handle = create_pycbc_query_stream(bridge);
    if (stream_handle == nullptr) {
      return nullptr;
    }
    track_query_stream(bridge);
    auto on_stream = [bridge](cq::stream stream,
                              couchbase::core::error_context::conversational_query ctx) {
      const auto ec = ctx.base.ec;
      bridge->attach(std::make_shared<cq_row_source>(std::move(stream), std::move(ctx)), ec);
    };
    {
      gil_release_guard no_gil;
      submit(cluster_, std::move(request), std::move(on_stream));
    }
    return reinterpret_cast<PyObject*>(stream_handle);
  } catch (const std::exception& e) {
    // Dealloc cancels the bridge, which ends the span.
    Py_XDECREF(reinterpret_cast<PyObject*>(stream_handle));
    set_runtime_error_if_unset(e.what());
    return nullptr;
  }
}

// A chat lifecycle operation: one result, as execute_mgmt_op. With a callback it is called with
// the result; without one this blocks until the result is ready. The result is a pycbc_result, or
// a pycbc_exception if the result could not be built, so the call always completes.
template<typename Request>
PyObject*
Connection::cq_lifecycle(PyObject* kwargs)
{
  PyObject* pyObj_callback = PyDict_GetItemString(kwargs, "callback");
  PyObject* pyObj_errback = nullptr;
  if (!validate_and_incref_callbacks(pyObj_callback, pyObj_errback)) {
    return nullptr;
  }
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> wrapper_span;
  Request request{};
  try {
    wrapper_span = wrapper_span_from_py(kwargs);
    request = request_from_py<Request>(kwargs, wrapper_span);
  } catch (const std::exception& e) {
    set_runtime_error_if_unset(e.what());
  }
  if (PyErr_Occurred()) {
    Py_XDECREF(pyObj_callback);
    return nullptr;
  }

  std::shared_ptr<std::promise<PyObject*>> barrier;
  std::future<PyObject*> fut;
  if (pyObj_callback == nullptr) {
    barrier = std::make_shared<std::promise<PyObject*>>();
    fut = barrier->get_future();
  }

  // Runs once, on an IO thread or, for a request the core refuses before sending, on this one.
  auto complete = [this, pyObj_callback, barrier, wrapper_span](cq::lifecycle_result result) {
    if (wrapper_span != nullptr) {
      wrapper_span->end();
      if (auto retries = get_cbpp_retries(result.ctx.base); retries > 0) {
        wrapper_span->add_tag("retries", retries);
      }
    }
    PyGILState_STATE state = PyGILState_Ensure();
    PyObject* pyObj_result = lifecycle_result_to_py(result);
    if (pyObj_result != nullptr) {
      add_core_span<pycbc_result>(pyObj_result, wrapper_span);
    } else {
      pyObj_result = build_pycbc_exception_from_python_exc(
        "Failed to process operation result.", __FILE__, __LINE__);
    }
    if (pyObj_callback != nullptr) {
      PyObject* ret = PyObject_CallFunctionObjArgs(
        pyObj_callback, pyObj_result != nullptr ? pyObj_result : Py_None, nullptr);
      if (ret == nullptr) {
        PyErr_WriteUnraisable(pyObj_callback);
      }
      Py_XDECREF(ret);
      Py_XDECREF(pyObj_result);
      Py_DECREF(pyObj_callback);
    } else {
      // The reference moves to the waiting caller.
      barrier->set_value(pyObj_result);
    }
    PyGILState_Release(state);
  };
  try {
    gil_release_guard no_gil;
    submit(cluster_, std::move(request), std::move(complete));
  } catch (const std::exception& e) {
    // Whether the core kept the completion is unknown here, so the callback reference is left to
    // it rather than risk releasing it twice. The core calls here do not throw in practice.
    set_runtime_error_if_unset(e.what());
    return nullptr;
  }

  if (barrier) {
    PyObject* pyObj_result = nullptr;
    {
      gil_release_guard no_gil;
      pyObj_result = fut.get();
    }
    if (pyObj_result == nullptr) {
      set_runtime_error_if_unset("Failed to process operation result.");
    }
    return pyObj_result;
  }
  Py_RETURN_NONE;
}

PyObject*
Connection::conversational_query(PyObject* kwargs)
{
  return cq_row_stream<cq::one_shot_request>(kwargs);
}

PyObject*
Connection::conversational_query_ask(PyObject* kwargs)
{
  return cq_row_stream<cq::ask_request>(kwargs);
}

PyObject*
Connection::conversational_query_begin_chat(PyObject* kwargs)
{
  return cq_lifecycle<cq::begin_chat_request>(kwargs);
}

PyObject*
Connection::conversational_query_pause(PyObject* kwargs)
{
  return cq_lifecycle<cq::pause_request>(kwargs);
}

PyObject*
Connection::conversational_query_resume(PyObject* kwargs)
{
  return cq_lifecycle<cq::resume_request>(kwargs);
}

PyObject*
Connection::conversational_query_end(PyObject* kwargs)
{
  return cq_lifecycle<cq::end_request>(kwargs);
}

} // namespace pycbc
