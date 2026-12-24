/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "analytics/MetricReports.h"

#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>
#include <iterator>
#include <thread>

#include <fmt/format.h>
#include <folly/Unicode.h>
#include <folly/io/IOBufQueue.h>

#include "SessionUidExtension.h"
#include "logging/access/AccessLogPeriodic.h"

namespace openmoq::moqx::analytics {

namespace {

constexpr std::string_view kReportVersion = "draft-00";

// Text for a JSON string: valid UTF-8 is kept, and each other byte is written as \xHH. Kept
// here so that a report does not link the HTTP exporter.
std::string utf8Text(std::string_view text) {
  if (std::all_of(text.begin(), text.end(), [](unsigned char c) { return c < 0x80; })) {
    return std::string(text);
  }
  std::string out;
  out.reserve(text.size());
  const auto* p = reinterpret_cast<const unsigned char*>(text.data());
  const auto* end = p + text.size();
  while (p < end) {
    const auto* start = p;
    // On an invalid sequence, steps over one byte.
    folly::utf8ToCodePoint(p, end, /*skipOnError=*/true);
    if (p - start == 1 && *start >= 0x80) {
      fmt::format_to(std::back_inserter(out), "\\x{:02x}", *start);
    } else {
      out.append(reinterpret_cast<const char*>(start), p - start);
    }
  }
  return out;
}

double seconds(std::chrono::microseconds time) {
  return std::chrono::duration<double>(time).count();
}

std::string toString(folly::IOBufQueue& queue) {
  auto buf = queue.move();
  return buf ? buf->to<std::string>() : std::string();
}

void writeSetHead(admin::JsonWriter& w, std::string_view type, std::string_view id, uint64_t time) {
  w.field("type", type);
  w.field("id", id);
  w.field("timestamp", time);
}

std::string_view stateName(SessionSample::State state) {
  switch (state) {
  case SessionSample::State::Established:
    return "established";
  case SessionSample::State::Draining:
    return "draining";
  case SessionSample::State::Closed:
    return "closed";
  }
  return "established";
}

std::string relaySet(const ReporterInfo& reporter, const RelaySample& relay) {
  folly::IOBufQueue queue;
  folly::io::QueueAppender app(&queue, 512);
  admin::JsonWriter w(app);
  w.beginObject();
  writeSetHead(w, "relay", "relay:1", relay.timestamp);
  w.field("name", utf8Text(reporter.name));
  w.field("software", reporter.software);
  w.field("startedAt", reporter.startedAt);
  w.field("sessions", relay.sessions);
  w.field("subscriptions", relay.subscriptions);
  w.field("publishers", relay.publishers);
  w.field("tracks", relay.tracks);
  w.field("bytesReceived", relay.bytesReceived);
  w.field("bytesSent", relay.bytesSent);
  if (relay.totalCpuTime) {
    w.field("totalCpuTime", *relay.totalCpuTime);
    w.field("cpuCapacity", uint64_t(std::max(1u, std::thread::hardware_concurrency())));
  }
  if (relay.residentMemory) {
    w.field("residentMemory", *relay.residentMemory);
  }
  w.endObject();
  return toString(queue);
}

std::string trackSet(const TrackSample& track, uint64_t timestamp) {
  folly::IOBufQueue queue;
  folly::io::QueueAppender app(&queue, 512);
  admin::JsonWriter w(app);
  std::string id = "relay-track:";
  for (const auto& element : track.trackNamespace) {
    id += utf8Text(element);
    id += '/';
  }
  id += utf8Text(track.trackName);
  w.beginObject();
  writeSetHead(w, "relay-track", id, timestamp);
  w.key("namespace");
  w.beginArray();
  for (const auto& element : track.trackNamespace) {
    w.strVal(utf8Text(element));
  }
  w.endArray();
  w.field("trackName", utf8Text(track.trackName));
  w.field("subscribers", track.subscribers);
  w.field("objectsReceived", track.objectsReceived);
  w.field("bytesReceived", track.bytesReceived);
  w.field("objectsSent", track.objectsSent);
  w.field("bytesSent", track.bytesSent);
  w.endObject();
  return toString(queue);
}

std::string sessionSets(const SessionSample& session) {
  folly::IOBufQueue queue;
  folly::io::QueueAppender app(&queue, 512);
  admin::JsonWriter w(app);
  writeSessionSet(w, session, session.transport.has_value());
  if (session.transport) {
    writeTransportSet(w, session);
  }
  return toString(queue);
}

} // namespace

uint64_t unixMillis(std::chrono::system_clock::time_point time) {
  return uint64_t(
      std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch()).count()
  );
}

std::chrono::milliseconds waitForNextMultiple(
    std::optional<std::chrono::system_clock::time_point>& boundary,
    std::chrono::milliseconds interval
) {
  const auto now = std::chrono::system_clock::now();
  auto next = boundary ? *boundary + interval : logging::nextMultiple(now, interval);
  if (next <= now || next - now > 2 * interval) {
    next = logging::nextMultiple(now, interval);
  }
  boundary = next;
  return std::max(
      std::chrono::milliseconds(1),
      std::chrono::duration_cast<std::chrono::milliseconds>(next - now)
  );
}

void sampleProcess(RelaySample& sample) {
  rusage usage{};
  if (::getrusage(RUSAGE_SELF, &usage) == 0) {
    sample.totalCpuTime = double(usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) +
                          double(usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
  }
#ifdef __linux__
  // The second field counts resident pages.
  std::ifstream statm("/proc/self/statm");
  uint64_t size = 0;
  uint64_t resident = 0;
  if (statm >> size >> resident) {
    sample.residentMemory = resident * uint64_t(::sysconf(_SC_PAGESIZE));
  }
#endif
}

void writeSessionSet(admin::JsonWriter& w, const SessionSample& session, bool withTransport) {
  w.beginObject();
  writeSetHead(w, "session", fmt::format("session:{}", session.sessionId), session.timestamp);
  w.field("state", stateName(session.state));
  w.field("sessionUid", sessionUidText(session.sessionUid));
  if (withTransport) {
    w.field("role", std::string_view("server"));
    w.field("transportId", fmt::format("transport:{}", session.sessionId));
    w.field("version", fmt::format("draft-{}", session.draft));
  }
  if (session.startedAt) {
    w.field("startedAt", session.startedAt);
  }
  if (session.state == SessionSample::State::Closed) {
    w.field("ended", true);
  }
  w.endObject();
}

void writeTransportSet(admin::JsonWriter& w, const SessionSample& session) {
  const auto& transport = *session.transport;
  w.beginObject();
  writeSetHead(w, "transport", fmt::format("transport:{}", session.sessionId), session.timestamp);
  w.field("sessionId", fmt::format("session:{}", session.sessionId));
  w.field("bytesSent", transport.bytesSent);
  w.field("bytesReceived", transport.bytesReceived);
  w.field("packetsSent", transport.packetsSent);
  w.field("packetsLost", transport.packetsLost);
  if (transport.latestRtt) {
    w.field("latestRtt", seconds(*transport.latestRtt));
  }
  if (transport.minRtt) {
    w.field("minRtt", seconds(*transport.minRtt));
  }
  w.field("smoothedRtt", seconds(transport.smoothedRtt));
  w.field("rttVar", seconds(transport.rttVar));
  w.field("congestionWindow", transport.congestionWindow);
  w.field("bytesInFlight", transport.bytesInFlight);
  if (transport.availableBitrate) {
    w.field("availableBitrate", *transport.availableBitrate);
  }
  if (session.state == SessionSample::State::Closed) {
    w.field("ended", true);
  }
  w.endObject();
}

std::vector<MetricReportPart> buildMetricReports(
    const ReporterInfo& reporter,
    const RelaySample& relay,
    const std::vector<SessionSample>& sessions,
    uint64_t sequence,
    size_t maxBytes
) {
  // Each entry is what must stay in one part.
  std::vector<std::string> groups;
  groups.reserve(1 + relay.trackSamples.size() + sessions.size());
  groups.push_back(relaySet(reporter, relay));
  for (const auto& track : relay.trackSamples) {
    groups.push_back(trackSet(track, relay.timestamp));
  }
  for (const auto& session : sessions) {
    groups.push_back(sessionSets(session));
  }

  // A part closes before the group that would take it over maxBytes.
  constexpr size_t kEnvelopeBytes = 200;
  std::vector<std::string> bodies;
  std::string sets;
  for (const auto& group : groups) {
    if (!sets.empty() && sets.size() + group.size() + kEnvelopeBytes > maxBytes) {
      bodies.push_back(std::move(sets));
      sets.clear();
    }
    if (!sets.empty()) {
      sets += ',';
    }
    sets += group;
  }
  bodies.push_back(std::move(sets));

  std::vector<MetricReportPart> parts;
  parts.reserve(bodies.size());
  for (size_t i = 0; i < bodies.size(); ++i) {
    parts.push_back(MetricReportPart{
        .body = fmt::format(
            R"({{"version":"{}","reporter":{{"id":"{}","relay":true}},"generatedAt":{},)"
            R"("sequence":{},"sets":[{}]}})",
            kReportVersion,
            reporter.reporterId,
            relay.timestamp,
            sequence + i,
            bodies[i]
        ),
        .sequence = sequence + i,
        .part = i + 1,
        .parts = bodies.size(),
    });
  }
  return parts;
}

} // namespace openmoq::moqx::analytics
