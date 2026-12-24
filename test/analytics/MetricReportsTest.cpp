/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "analytics/MetricReports.h"

#include <folly/json.h>
#include <folly/portability/GTest.h>

namespace openmoq::moqx::analytics {
namespace {

using namespace std::chrono_literals;

ReporterInfo reporter() {
  return ReporterInfo{
      .reporterId = "edge-1.0a1b2c3d",
      .name = "edge 1",
      .software = "moqx v1.2.3",
      .startedAt = 1797790000000,
  };
}

RelaySample relay() {
  RelaySample sample{
      .timestamp = 1797800000000,
      .sessions = 3,
      .subscriptions = 4,
      .publishers = 1,
      .tracks = 1,
      .bytesReceived = 52000,
      .bytesSent = 101000,
      .totalCpuTime = 12.5,
      .residentMemory = 4096,
  };
  sample.trackSamples.push_back(TrackSample{
      .trackNamespace = {"live", "demo"},
      .trackName = "video",
      .subscribers = 2,
      .objectsReceived = 90,
      .bytesReceived = 52000,
      .objectsSent = 180,
      .bytesSent = 101000,
  });
  return sample;
}

SessionSample session(uint64_t id, bool transport = true) {
  SessionSample sample{
      .sessionId = id,
      .sessionUid = 0x1f,
      .draft = 22,
      .startedAt = 1797799000000,
      .timestamp = 1797799999000,
  };
  if (transport) {
    sample.transport = TransportSample{
        .bytesSent = 7000,
        .bytesReceived = 300,
        .packetsSent = 40,
        .packetsLost = 2,
        .smoothedRtt = 25ms,
        .rttVar = 3ms,
        .latestRtt = 30ms,
        .congestionWindow = 14000,
        .bytesInFlight = 1200,
        .availableBitrate = 5'000'000,
    };
  }
  return sample;
}

const folly::dynamic* findSet(const folly::dynamic& report, std::string_view id) {
  for (const auto& set : report["sets"]) {
    if (set["id"] == id) {
      return &set;
    }
  }
  return nullptr;
}

TEST(MetricReportsTest, ASampleThatFitsIsOneReportWithEverySet) {
  auto parts =
      buildMetricReports(reporter(), relay(), {session(7), session(8, false)}, 40, 1 << 20);
  ASSERT_EQ(parts.size(), 1u);
  EXPECT_EQ(parts[0].sequence, 40u);
  EXPECT_EQ(parts[0].part, 1u);
  EXPECT_EQ(parts[0].parts, 1u);
  auto report = folly::parseJson(parts[0].body);
  EXPECT_EQ(report["version"], "draft-00");
  EXPECT_EQ(report["reporter"]["id"], "edge-1.0a1b2c3d");
  EXPECT_EQ(report["reporter"]["relay"], true);
  EXPECT_EQ(report["generatedAt"], 1797800000000);
  EXPECT_EQ(report["sequence"], 40);
  ASSERT_EQ(report["sets"].size(), 5u);

  const auto& relaySet = *findSet(report, "relay:1");
  EXPECT_EQ(relaySet["type"], "relay");
  EXPECT_EQ(relaySet["timestamp"], 1797800000000);
  EXPECT_EQ(relaySet["name"], "edge 1");
  EXPECT_EQ(relaySet["software"], "moqx v1.2.3");
  EXPECT_EQ(relaySet["startedAt"], 1797790000000);
  EXPECT_EQ(relaySet["sessions"], 3);
  EXPECT_EQ(relaySet["subscriptions"], 4);
  EXPECT_EQ(relaySet["publishers"], 1);
  EXPECT_EQ(relaySet["tracks"], 1);
  EXPECT_EQ(relaySet["bytesReceived"], 52000);
  EXPECT_EQ(relaySet["bytesSent"], 101000);
  EXPECT_DOUBLE_EQ(relaySet["totalCpuTime"].asDouble(), 12.5);
  EXPECT_GE(relaySet["cpuCapacity"].asInt(), 1);
  EXPECT_EQ(relaySet["residentMemory"], 4096);

  const auto& track = *findSet(report, "relay-track:live/demo/video");
  EXPECT_EQ(track["type"], "relay-track");
  EXPECT_EQ(track["namespace"], folly::dynamic::array("live", "demo"));
  EXPECT_EQ(track["trackName"], "video");
  EXPECT_EQ(track["subscribers"], 2);
  EXPECT_EQ(track["objectsReceived"], 90);
  EXPECT_EQ(track["bytesSent"], 101000);

  const auto& sessionSet = *findSet(report, "session:7");
  EXPECT_EQ(sessionSet["type"], "session");
  EXPECT_EQ(sessionSet["timestamp"], 1797799999000);
  EXPECT_EQ(sessionSet["state"], "established");
  EXPECT_EQ(sessionSet["sessionUid"], "000000000000001f");
  EXPECT_EQ(sessionSet["role"], "server");
  EXPECT_EQ(sessionSet["transportId"], "transport:7");
  EXPECT_EQ(sessionSet["version"], "draft-22");
  EXPECT_EQ(sessionSet["startedAt"], 1797799000000);
  EXPECT_EQ(sessionSet.count("ended"), 0u);

  const auto& transport = *findSet(report, "transport:7");
  EXPECT_EQ(transport["sessionId"], "session:7");
  EXPECT_EQ(transport["bytesSent"], 7000);
  EXPECT_EQ(transport["bytesReceived"], 300);
  EXPECT_EQ(transport["packetsLost"], 2);
  EXPECT_DOUBLE_EQ(transport["smoothedRtt"].asDouble(), 0.025);
  EXPECT_DOUBLE_EQ(transport["rttVar"].asDouble(), 0.003);
  EXPECT_DOUBLE_EQ(transport["latestRtt"].asDouble(), 0.03);
  EXPECT_EQ(transport["congestionWindow"], 14000);
  EXPECT_EQ(transport["bytesInFlight"], 1200);
  EXPECT_EQ(transport["availableBitrate"], 5'000'000);
  // What was not measured is absent, not 0.
  EXPECT_EQ(transport.count("minRtt"), 0u);

  // A session without transport figures has no transport set, and does not refer to one.
  EXPECT_EQ(findSet(report, "transport:8"), nullptr);
  EXPECT_EQ(findSet(report, "session:8")->count("transportId"), 0u);
}

TEST(MetricReportsTest, ALargeSampleGoesInPartsThatKeepASessionsSetsTogether) {
  std::vector<SessionSample> sessions;
  for (uint64_t id = 1; id <= 20; ++id) {
    sessions.push_back(session(id));
  }
  auto parts = buildMetricReports(reporter(), relay(), sessions, 5, 2000);
  ASSERT_GT(parts.size(), 2u);
  size_t sessionSets = 0;
  for (size_t i = 0; i < parts.size(); ++i) {
    EXPECT_EQ(parts[i].part, i + 1);
    EXPECT_EQ(parts[i].parts, parts.size());
    EXPECT_EQ(parts[i].sequence, 5 + i);
    EXPECT_LE(parts[i].body.size(), 2000u);
    // Each part is a whole report of the same sample.
    auto report = folly::parseJson(parts[i].body);
    EXPECT_EQ(report["generatedAt"], 1797800000000);
    EXPECT_EQ(report["sequence"], 5 + i);
    for (const auto& set : report["sets"]) {
      if (set["type"] == "session") {
        ++sessionSets;
        EXPECT_NE(findSet(report, set["transportId"].asString()), nullptr);
      }
    }
    // The relay-wide sets come first.
    EXPECT_EQ(findSet(report, "relay:1") != nullptr, i == 0);
  }
  EXPECT_EQ(sessionSets, 20u);
}

TEST(MetricReportsTest, AClosedSessionIsMarkedEnded) {
  auto closed = session(7);
  closed.state = SessionSample::State::Closed;
  auto draining = session(8, false);
  draining.state = SessionSample::State::Draining;
  auto parts = buildMetricReports(reporter(), RelaySample{}, {closed, draining}, 0, 1 << 20);
  auto report = folly::parseJson(parts[0].body);

  EXPECT_EQ((*findSet(report, "session:7"))["state"], "closed");
  EXPECT_EQ((*findSet(report, "session:7"))["ended"], true);
  EXPECT_EQ((*findSet(report, "transport:7"))["ended"], true);
  EXPECT_EQ((*findSet(report, "session:8"))["state"], "draining");
  EXPECT_EQ(findSet(report, "session:8")->count("ended"), 0u);
}

TEST(MetricReportsTest, ATrackNameThatIsNotUtf8StillMakesAValidReport) {
  auto sample = relay();
  sample.trackSamples[0].trackName = "vid\xff\"eo";
  auto parts = buildMetricReports(reporter(), sample, {}, 0, 1 << 20);
  auto report = folly::parseJson(parts[0].body);
  EXPECT_EQ(report["sets"][1]["trackName"], "vid\\xff\"eo");
}

TEST(MetricReportsTest, TheProcessSampleHasCpuTime) {
  RelaySample sample;
  sampleProcess(sample);
  ASSERT_TRUE(sample.totalCpuTime.has_value());
  EXPECT_GE(*sample.totalCpuTime, 0.0);
#ifdef __linux__
  ASSERT_TRUE(sample.residentMemory.has_value());
  EXPECT_GT(*sample.residentMemory, 0u);
#endif
}

} // namespace
} // namespace openmoq::moqx::analytics
