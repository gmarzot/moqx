/*
 * Copyright (c) OpenMOQ contributors.
 * This source code is licensed under the Apache 2.0 license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "analytics/AnalyticsCollector.h"

#include <atomic>
#include <chrono>
#include <thread>

#include <folly/coro/BlockingWait.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/json.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include "logging/otlp/FakeOtlpCollector.h"
#include "logging/otlp/OtlpTestUtils.h"

namespace openmoq::moqx::analytics {
namespace {

using namespace std::chrono_literals;
using logging::test::FakeOtlpCollector;
using logging::test::Reply;

class AnalyticsCollectorTest : public ::testing::Test {
protected:
  std::unique_ptr<AnalyticsCollector> makeCollector(AnalyticsCollectorOptions options = {}) {
    options.exporter.endpoint = otlp_.endpoint();
    options.envelope = logging::OtlpEnvelope{
        .relayId = "edge-1",
        .bootId = "0123456789abcdef",
        .host = "host-a",
        .version = "v1.2.3",
    };
    auto collector = AnalyticsCollector::make(*evb_.getEventBase(), std::move(options));
    EXPECT_TRUE(collector.hasValue()) << collector.error();
    return std::move(*collector);
  }

  // Runs after the reports posted so far, so it sends them.
  void shutdown(AnalyticsCollector& collector, std::chrono::milliseconds limit = 5s) {
    folly::coro::blockingWait(
        folly::coro::co_withExecutor(evb_.getEventBase(), collector.shutdown(limit))
    );
  }

  bool waitForRequests(size_t count) {
    for (int i = 0; i < 1000; ++i) {
      if (otlp_.requests().size() >= count) {
        return true;
      }
      std::this_thread::sleep_for(10ms);
    }
    return false;
  }

  static ClientReport report(std::string body, uint64_t sessionId = 42) {
    return ClientReport{
        .body = std::move(body),
        .sessionId = sessionId,
        .sessionUid = 0x1f,
        .arrival = std::chrono::system_clock::time_point(1797800000123ms),
    };
  }

  static folly::dynamic records(const folly::dynamic& request) {
    return request["resourceLogs"][0]["scopeLogs"][0]["logRecords"];
  }

  FakeOtlpCollector otlp_;
  folly::ScopedEventBaseThread evb_;
};

TEST_F(AnalyticsCollectorTest, AClientReportIsOneMetricReportRecord) {
  auto collector = makeCollector();
  const std::string body = R"({"version":"draft-00","sequence":3,"sets":[]})";
  collector->clientReport(report(body));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  const auto& resourceLogs = requests[0]["resourceLogs"][0];
  EXPECT_EQ(
      logging::test::requireOtlpAttribute(
          resourceLogs["resource"]["attributes"],
          "service.instance.id"
      )["stringValue"],
      "edge-1"
  );
  EXPECT_EQ(resourceLogs["scopeLogs"][0]["scope"]["name"], "moq.analytics");
  auto sent = records(requests[0]);
  ASSERT_EQ(sent.size(), 1u);
  EXPECT_EQ(sent[0]["eventName"], "moq.metric_report");
  EXPECT_EQ(sent[0]["timeUnixNano"], "1797800000123000000");
  EXPECT_EQ(sent[0]["body"]["stringValue"], body);
  const auto& attributes = sent[0]["attributes"];
  EXPECT_EQ(logging::test::requireOtlpAttribute(attributes, "report.relay")["boolValue"], false);
  EXPECT_EQ(logging::test::requireOtlpAttribute(attributes, "relay.session.id")["intValue"], "42");
  EXPECT_TRUE(logging::test::otlpAttribute(attributes, "session_uid").isNull());
  EXPECT_EQ(collector->lost(), 0u);
}

TEST_F(AnalyticsCollectorTest, TheSessionUidIsSentWhenEnabled) {
  auto collector = makeCollector({.sessionUid = true});
  collector->clientReport(report("{}"));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  EXPECT_EQ(
      logging::test::requireOtlpAttribute(
          records(requests[0])[0]["attributes"],
          "session_uid"
      )["stringValue"],
      "000000000000001f"
  );
}

TEST_F(AnalyticsCollectorTest, ABodyThatIsNotUtf8IsSentEscaped) {
  auto collector = makeCollector();
  collector->clientReport(report("\xff{}"));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  EXPECT_EQ(records(requests[0])[0]["body"]["stringValue"], "\\xff{}");
}

TEST_F(AnalyticsCollectorTest, ReportsGoInBatches) {
  auto collector = makeCollector({.batchRecords = 2});
  for (uint64_t i = 0; i < 5; ++i) {
    collector->clientReport(report("{}", i));
  }
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 3u);
  EXPECT_EQ(records(requests[0]).size(), 2u);
  EXPECT_EQ(records(requests[1]).size(), 2u);
  EXPECT_EQ(records(requests[2]).size(), 1u);
}

TEST_F(AnalyticsCollectorTest, ABatchIsSentAgainAfterARetryableStatus) {
  otlp_.script(Reply{.status = 503});
  auto collector = makeCollector({.flushInterval = 10ms});
  collector->clientReport(report("{}"));
  ASSERT_TRUE(waitForRequests(2));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 2u);
  EXPECT_EQ(records(requests[1]).size(), 1u);
  EXPECT_EQ(collector->lost(), 0u);
}

TEST_F(AnalyticsCollectorTest, ARefusedBatchIsLostAndTheNextOneIsSent) {
  otlp_.script(Reply{.status = 400});
  auto collector = makeCollector({.batchRecords = 1});
  collector->clientReport(report("{}", 1));
  collector->clientReport(report("{}", 2));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 2u);
  // The loss is reported ahead of the next batch.
  auto second = records(requests[1]);
  ASSERT_EQ(second.size(), 2u);
  EXPECT_EQ(second[0]["eventName"], "LOG_DROPPED");
  EXPECT_EQ(
      logging::test::requireOtlpAttribute(second[0]["attributes"], "dropped")["intValue"],
      "1"
  );
  EXPECT_EQ(collector->lost(), 1u);
}

TEST_F(AnalyticsCollectorTest, AFullQueueDropsTheOldestAndReportsTheLoss) {
  // The flush wait holds the first POST until shutdown() cuts it short.
  auto collector = makeCollector({.queueRecords = 2, .flushInterval = 60s});
  for (uint64_t i = 0; i < 5; ++i) {
    collector->clientReport(report("{}", i));
  }
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  auto sent = records(requests[0]);
  ASSERT_EQ(sent.size(), 3u);
  EXPECT_EQ(sent[0]["eventName"], "LOG_DROPPED");
  EXPECT_EQ(logging::test::requireOtlpAttribute(sent[0]["attributes"], "dropped")["intValue"], "3");
  EXPECT_EQ(
      logging::test::requireOtlpAttribute(sent[1]["attributes"], "relay.session.id")["intValue"],
      "3"
  );
  EXPECT_EQ(
      logging::test::requireOtlpAttribute(sent[2]["attributes"], "relay.session.id")["intValue"],
      "4"
  );
  EXPECT_EQ(collector->lost(), 3u);
}

TEST_F(AnalyticsCollectorTest, ShutdownGivesUpOnACollectorThatDoesNotAnswer) {
  otlp_.script(Reply{.hang = true});
  auto collector = makeCollector();
  collector->clientReport(report("{}", 1));
  collector->clientReport(report("{}", 2));
  const auto start = std::chrono::steady_clock::now();
  shutdown(*collector, 200ms);

  EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
  EXPECT_EQ(collector->lost(), 2u);
}

TEST_F(AnalyticsCollectorTest, ShutdownEndsAPostThatBeganBeforeIt) {
  otlp_.script(Reply{.hang = true});
  AnalyticsCollectorOptions options{.flushInterval = 10ms};
  options.exporter.timeout = 60s;
  auto collector = makeCollector(std::move(options));
  collector->clientReport(report("{}"));
  // Long enough for the POST to start.
  std::this_thread::sleep_for(300ms);
  const auto start = std::chrono::steady_clock::now();
  shutdown(*collector, 200ms);

  EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
  EXPECT_EQ(collector->lost(), 1u);
}

TEST_F(AnalyticsCollectorTest, ReportsWaitingForTheEventBaseCountAgainstTheQueue) {
  auto collector = makeCollector({.queueBytes = 2700});
  folly::Baton<> release;
  evb_.getEventBase()->runInEventBaseThread([&] { release.wait(); });
  const std::string body(1000, 'x');
  for (uint64_t i = 0; i < 5; ++i) {
    collector->clientReport(report(body, i));
  }
  // Two fit in the limit; the rest never reach the EventBase.
  EXPECT_EQ(collector->lost(), 3u);
  release.post();
  shutdown(*collector);

  EXPECT_EQ(collector->lost(), 3u);
  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  // The loss report and the two that fit.
  EXPECT_EQ(records(requests[0]).size(), 3u);
}

TEST_F(AnalyticsCollectorTest, TheBodyIsGzippedWhenAsked) {
  AnalyticsCollectorOptions options;
  options.exporter.gzip = true;
  auto collector = makeCollector(std::move(options));
  const std::string body(4000, 'x');
  collector->clientReport(report(body));
  shutdown(*collector);

  auto requests = otlp_.requests();
  ASSERT_EQ(requests.size(), 1u);
  EXPECT_EQ(records(requests[0])[0]["body"]["stringValue"], body);
  EXPECT_EQ(otlp_.requestHeaders()[0]["content-encoding"], "gzip");
  // The fake collector reads content-length bytes, so this is the compressed size.
  EXPECT_LT(std::stoul(otlp_.requestHeaders()[0]["content-length"]), 1000u);
}

class MetricReportExportTest : public AnalyticsCollectorTest {
protected:
  std::unique_ptr<AnalyticsCollector> makeReporter(size_t maxReportBytes = 256 * 1024) {
    AnalyticsCollectorOptions options{.flushInterval = 10ms};
    options.reporter = ReporterInfo{
        .reporterId = "edge-1.0a1b2c3d",
        .name = "edge-1",
        .software = "moqx test",
        .startedAt = 1797790000000,
    };
    options.statsInterval = 100ms;
    options.maxReportBytes = maxReportBytes;
    options.relaySampler = [this]() -> folly::coro::Task<RelaySample> {
      ++samples_;
      co_return RelaySample{.sessions = 2};
    };
    auto collector = makeCollector(std::move(options));
    evb_.getEventBase()->runInEventBaseThreadAndWait([&] { collector->startMetricReports(); });
    return collector;
  }

  void stop(AnalyticsCollector& collector) {
    folly::coro::blockingWait(
        folly::coro::co_withExecutor(evb_.getEventBase(), collector.stopMetricReports())
    );
    shutdown(collector);
  }

  // Every relay report sent so far, as (record, parsed body).
  std::vector<std::pair<folly::dynamic, folly::dynamic>> reports() {
    std::vector<std::pair<folly::dynamic, folly::dynamic>> out;
    for (const auto& request : otlp_.requests()) {
      for (const auto& record : records(request)) {
        out.emplace_back(record, folly::parseJson(record["body"]["stringValue"].asString()));
      }
    }
    return out;
  }

  static SessionSample sessionSample(uint64_t id, SessionSample::State state) {
    return SessionSample{.sessionId = id, .sessionUid = id, .draft = 22, .state = state};
  }

  static bool hasSet(const folly::dynamic& report, std::string_view id) {
    for (const auto& set : report["sets"]) {
      if (set["id"] == id) {
        return true;
      }
    }
    return false;
  }

  std::atomic<int> samples_{0};
};

TEST_F(MetricReportExportTest, EachIntervalSendsOneRelayReport) {
  auto collector = makeReporter();
  ASSERT_TRUE(waitForRequests(2));
  stop(*collector);

  auto sent = reports();
  ASSERT_GE(sent.size(), 2u);
  for (size_t i = 0; i < sent.size(); ++i) {
    const auto& [record, body] = sent[i];
    EXPECT_EQ(record["eventName"], "moq.metric_report");
    const auto& attributes = record["attributes"];
    using logging::test::requireOtlpAttribute;
    EXPECT_EQ(requireOtlpAttribute(attributes, "reporter.id")["stringValue"], "edge-1.0a1b2c3d");
    EXPECT_EQ(requireOtlpAttribute(attributes, "report.relay")["boolValue"], true);
    EXPECT_EQ(requireOtlpAttribute(attributes, "report.version")["stringValue"], "draft-00");
    EXPECT_EQ(requireOtlpAttribute(attributes, "report.sequence")["intValue"], std::to_string(i));
    EXPECT_EQ(requireOtlpAttribute(attributes, "report.part")["intValue"], "1");
    EXPECT_EQ(requireOtlpAttribute(attributes, "report.parts")["intValue"], "1");
    EXPECT_EQ(body["sequence"], i);
    EXPECT_EQ(body["sets"][0]["type"], "relay");
    EXPECT_EQ(body["sets"][0]["sessions"], 2);
    // The record's time is the report's.
    EXPECT_EQ(record["timeUnixNano"], body["generatedAt"].asString() + "000000");
    // Samples fall on wall-clock multiples of the interval, give or take the timer.
    const auto offset = body["generatedAt"].asInt() % 100;
    EXPECT_TRUE(offset < 40 || offset > 60) << offset;
  }
  EXPECT_EQ(collector->lost(), 0u);
}

TEST_F(MetricReportExportTest, ASessionIsReportedUntilItClosesAndThenOnceMore) {
  auto collector = makeReporter();
  collector->sessionSamples({sessionSample(7, SessionSample::State::Established)});
  ASSERT_TRUE(waitForRequests(2));
  collector->sessionSamples({sessionSample(7, SessionSample::State::Closed)});
  const auto before = otlp_.requests().size();
  ASSERT_TRUE(waitForRequests(before + 3));
  stop(*collector);

  int open = 0;
  int ended = 0;
  bool afterEnd = false;
  for (const auto& [record, body] : reports()) {
    if (!hasSet(body, "session:7")) {
      afterEnd = afterEnd || ended > 0;
      continue;
    }
    EXPECT_FALSE(afterEnd) << "the session came back after its last report";
    for (const auto& set : body["sets"]) {
      if (set["id"] == "session:7") {
        ++(set.count("ended") ? ended : open);
      }
    }
  }
  EXPECT_GE(open, 1);
  EXPECT_EQ(ended, 1);
  EXPECT_TRUE(afterEnd);
}

TEST_F(MetricReportExportTest, ALargeSampleIsSeveralRecords) {
  auto collector = makeReporter(/*maxReportBytes=*/600);
  std::vector<SessionSample> sessions;
  for (uint64_t id = 1; id <= 10; ++id) {
    sessions.push_back(sessionSample(id, SessionSample::State::Established));
  }
  collector->sessionSamples(std::move(sessions));
  ASSERT_TRUE(waitForRequests(1));
  stop(*collector);

  // The parts of the first sample that had the sessions.
  for (const auto& [record, body] : reports()) {
    using logging::test::requireOtlpAttribute;
    const auto parts = requireOtlpAttribute(record["attributes"], "report.parts")["intValue"];
    if (parts == "1") {
      continue;
    }
    EXPECT_GT(std::stoi(parts.asString()), 1);
    EXPECT_LE(record["body"]["stringValue"].asString().size(), 600u);
    return;
  }
  FAIL() << "no sample was sent in parts";
}

TEST_F(MetricReportExportTest, StoppingEndsTheSamples) {
  auto collector = makeReporter();
  ASSERT_TRUE(waitForRequests(1));
  stop(*collector);
  const int taken = samples_;
  std::this_thread::sleep_for(300ms);
  EXPECT_EQ(samples_, taken);
}

TEST_F(AnalyticsCollectorTest, AReportAfterShutdownIsDropped) {
  auto collector = makeCollector();
  shutdown(*collector);
  collector->clientReport(report("{}"));
  evb_.getEventBase()->runInEventBaseThreadAndWait([] {});

  EXPECT_TRUE(otlp_.requests().empty());
  EXPECT_EQ(collector->lost(), 1u);
}

} // namespace
} // namespace openmoq::moqx::analytics
