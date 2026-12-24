/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "analytics/SessionSampler.h"

#include <algorithm>
#include <memory>

#include <moxygen/MoQVersions.h>

namespace openmoq::moqx::analytics {

SessionSample
sampleSession(moxygen::MoQSession& session, uint64_t startedAt, SessionSample::State state) {
  SessionSample sample{
      .sessionId = session.sessionId().value,
      .sessionUid = session.mlogSessionId(),
      .draft = moxygen::getDraftMajorVersion(session.getNegotiatedVersion()),
      .state = state,
      .startedAt = startedAt,
      .timestamp = unixMillis(std::chrono::system_clock::now()),
  };
  const auto info = session.getTransportInfo();
  // A transport that reports no RTT reports nothing.
  if (info.srtt.count() == 0) {
    return sample;
  }
  TransportSample transport{
      .bytesSent = info.bytesSent,
      .bytesReceived = info.bytesRecvd,
      .packetsSent = info.totalPacketsSent,
      .packetsLost = info.totalPacketsMarkedLost,
      .smoothedRtt = info.srtt,
      .rttVar = info.rttvar,
      .congestionWindow = info.congestionWindow,
      .bytesInFlight = info.bytesInFlight,
  };
  if (info.maybeLrtt) {
    transport.latestRtt = *info.maybeLrtt;
  }
  if (info.maybeMinRtt) {
    transport.minRtt = *info.maybeMinRtt;
  }
  if (info.pacingInterval.count() > 0 && info.pacingBurstSize > 0) {
    // The pacer sends pacingBurstSize packets of mss bytes every pacingInterval.
    transport.availableBitrate =
        info.pacingBurstSize * info.mss * 8 * 1'000'000 / uint64_t(info.pacingInterval.count());
  }
  sample.transport = transport;
  return sample;
}

namespace {

// An executor belongs to one thread, so its sampler lives with that thread.
auto& samplers() {
  thread_local folly::F14FastMap<moxygen::MoQExecutor*, std::unique_ptr<SessionSampler>> local;
  return local;
}

} // namespace

SessionSampler& SessionSampler::on(
    moxygen::MoQExecutor& exec,
    AnalyticsSink& sink,
    std::chrono::milliseconds interval
) {
  auto& sampler = samplers()[&exec];
  if (!sampler) {
    sampler = std::make_unique<SessionSampler>(exec, sink, interval);
  }
  return *sampler;
}

void SessionSampler::releaseIfIdle() {
  if (sessions_.empty() && pending_.empty()) {
    cancelTimerCallback();
    // Destroys this sampler: it must not outlive its executor or its sink.
    samplers().erase(&exec_);
  }
}

void SessionSampler::add(moxygen::MoQSession& session) {
  const bool first = sessions_.empty();
  sessions_.emplace(&session, Entry{.startedAt = unixMillis(std::chrono::system_clock::now())});
  if (first && pending_.empty()) {
    scheduleNext();
  }
}

void SessionSampler::draining(moxygen::MoQSession& session) {
  if (auto entry = sessions_.find(&session); entry != sessions_.end()) {
    entry->second.draining = true;
  }
}

void SessionSampler::remove(moxygen::MoQSession& session) {
  auto entry = sessions_.find(&session);
  if (entry == sessions_.end()) {
    return;
  }
  std::vector<SessionSample> last;
  last.push_back(sampleSession(session, entry->second.startedAt, SessionSample::State::Closed));
  sessions_.erase(entry);
  sink_.sessionSamples(std::move(last));
  releaseIfIdle();
}

void SessionSampler::scheduleNext() {
  exec_.scheduleTimeout(this, waitForNextMultiple(boundary_, interval_));
}

void SessionSampler::timeoutExpired() noexcept {
  if (pending_.empty()) {
    pending_.reserve(sessions_.size());
    for (const auto& [session, entry] : sessions_) {
      pending_.push_back(session);
    }
  }
  std::vector<SessionSample> samples;
  samples.reserve(std::min(pending_.size(), kPerTurn));
  for (size_t read = 0; read < kPerTurn && !pending_.empty(); ++read) {
    auto* session = pending_.back();
    pending_.pop_back();
    auto entry = sessions_.find(session);
    if (entry == sessions_.end()) {
      continue;
    }
    samples.push_back(sampleSession(
        *session,
        entry->second.startedAt,
        entry->second.draining ? SessionSample::State::Draining : SessionSample::State::Established
    ));
  }
  if (!samples.empty()) {
    sink_.sessionSamples(std::move(samples));
  }
  if (!pending_.empty()) {
    // The rest of this sweep, in the executor's next turn.
    exec_.scheduleTimeout(this, std::chrono::milliseconds(0));
  } else if (!sessions_.empty()) {
    scheduleNext();
  } else {
    releaseIfIdle();
  }
}

} // namespace openmoq::moqx::analytics
