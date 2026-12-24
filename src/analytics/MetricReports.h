/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "admin/JsonWriter.h"

namespace openmoq::moqx::analytics {

// A session's QUIC figures. An unset member was not measured, and is left out of the set.
struct TransportSample {
  uint64_t bytesSent{0};
  uint64_t bytesReceived{0};
  uint64_t packetsSent{0};
  uint64_t packetsLost{0};
  std::chrono::microseconds smoothedRtt{0};
  std::chrono::microseconds rttVar{0};
  std::optional<std::chrono::microseconds> latestRtt;
  std::optional<std::chrono::microseconds> minRtt;
  uint64_t congestionWindow{0};
  uint64_t bytesInFlight{0};
  // Bits per second, from the pacer.
  std::optional<uint64_t> availableBitrate;
};

// One client session as the relay sees it, read on the session's thread.
struct SessionSample {
  enum class State { Established, Draining, Closed };

  // The relay's number for the session, the access log's `session`.
  uint64_t sessionId{0};
  uint64_t sessionUid{0};
  // The MoQT draft, such as 22.
  uint64_t draft{0};
  State state{State::Established};
  // Milliseconds since the epoch.
  uint64_t startedAt{0};
  uint64_t timestamp{0};
  std::optional<TransportSample> transport;
};

struct TrackSample {
  std::vector<std::string> trackNamespace;
  std::string trackName;
  int64_t subscribers{0};
  uint64_t objectsReceived{0};
  uint64_t bytesReceived{0};
  uint64_t objectsSent{0};
  uint64_t bytesSent{0};
};

// The relay as a whole.
struct RelaySample {
  uint64_t timestamp{0};
  int64_t sessions{0};
  int64_t subscriptions{0};
  int64_t publishers{0};
  uint64_t tracks{0};
  uint64_t bytesReceived{0};
  uint64_t bytesSent{0};
  // Of the process, in seconds; unset where the platform does not tell.
  std::optional<double> totalCpuTime;
  std::optional<uint64_t> residentMemory;
  // Empty, with tracks set, when there are more tracks than the limit asked for.
  std::vector<TrackSample> trackSamples;
};

// The relay's identity in its reports.
struct ReporterInfo {
  std::string reporterId;
  std::string name;
  std::string software;
  uint64_t startedAt{0};
};

uint64_t unixMillis(std::chrono::system_clock::time_point time);

// The wait until the next wall-clock multiple of interval. A timer can fire a little early, so
// boundary holds the multiple last waited for, and the next one is an interval later; a clock
// step starts again from now.
std::chrono::milliseconds waitForNextMultiple(
    std::optional<std::chrono::system_clock::time_point>& boundary,
    std::chrono::milliseconds interval
);

// The process's CPU time and resident memory, where the platform gives them.
void sampleProcess(RelaySample& sample);

// Each writes one set object. withTransport adds the members that refer to the session's
// transport set, for a report that carries one.
void writeSessionSet(admin::JsonWriter& w, const SessionSample& session, bool withTransport);
void writeTransportSet(admin::JsonWriter& w, const SessionSample& session);

// One exported report, a part of a sample.
struct MetricReportPart {
  std::string body;
  uint64_t sequence{0};
  // From 1.
  size_t part{0};
  size_t parts{0};
};

// Builds the relay's Metric Reports for one sample. A sample over maxBytes goes in parts, each a
// whole report with the same generatedAt: the relay-wide sets first, and a session's sets
// together in one part. sequence is the first part's and counts up.
std::vector<MetricReportPart> buildMetricReports(
    const ReporterInfo& reporter,
    const RelaySample& relay,
    const std::vector<SessionSample>& sessions,
    uint64_t sequence,
    size_t maxBytes
);

} // namespace openmoq::moqx::analytics
