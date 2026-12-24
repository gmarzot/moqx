/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <cstddef>
#include <vector>

#include <folly/container/F14Map.h>
#include <moxygen/MoQSession.h>
#include <moxygen/events/MoQExecutor.h>
#include <quic/common/events/QuicTimer.h>

#include "analytics/AnalyticsSink.h"
#include "analytics/MetricReports.h"

namespace openmoq::moqx::analytics {

// A session's figures now. Call on the session's executor.
SessionSample
sampleSession(moxygen::MoQSession& session, uint64_t startedAt, SessionSample::State state);

// Samples the client sessions of one executor every interval, on wall-clock multiples of it, and
// hands the samples to the sink in batches. A sweep reads at most kPerTurn sessions per timer
// turn, so a thread with many sessions is not held up. Every call runs on the executor.
class SessionSampler : private quic::QuicTimerCallback {
public:
  static constexpr size_t kPerTurn = 256;

  // The one for exec, made on first use and kept while it has a session. The sink must outlive
  // every session.
  static SessionSampler&
  on(moxygen::MoQExecutor& exec, AnalyticsSink& sink, std::chrono::milliseconds interval);

  SessionSampler(
      moxygen::MoQExecutor& exec,
      AnalyticsSink& sink,
      std::chrono::milliseconds interval
  )
      : exec_(exec), sink_(sink), interval_(interval) {}
  ~SessionSampler() override { cancelTimerCallback(); }

  void add(moxygen::MoQSession& session);
  // Marks the session draining in its later samples.
  void draining(moxygen::MoQSession& session);
  // Sends the session's last sample, with the state closed. The sampler may be gone afterwards.
  void remove(moxygen::MoQSession& session);

  size_t size() const { return sessions_.size(); }

private:
  struct Entry {
    uint64_t startedAt{0};
    bool draining{false};
  };

  void timeoutExpired() noexcept override;
  void callbackCanceled() noexcept override {}
  void scheduleNext();
  // With no session left, removes this sampler from its thread. Nothing may touch it after.
  void releaseIfIdle();

  moxygen::MoQExecutor& exec_;
  AnalyticsSink& sink_;
  const std::chrono::milliseconds interval_;
  folly::F14FastMap<moxygen::MoQSession*, Entry> sessions_;
  // The sweep in progress: the sessions it has yet to read. One that ended meanwhile is skipped.
  std::vector<moxygen::MoQSession*> pending_;
  std::optional<std::chrono::system_clock::time_point> boundary_;
};

} // namespace openmoq::moqx::analytics
