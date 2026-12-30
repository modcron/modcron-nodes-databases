// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.LogQuery;
import com.modcron.engine.ShutdownMode;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.EngineSettings;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.engine.spi.InMemoryConfigurationRepository;
import com.modcron.engine.spi.InMemoryContextRepository;
import com.modcron.engine.spi.InMemoryInboxRepository;
import com.modcron.kit.testing.FakeService.Answer;
import com.modcron.node.Context;
import com.modcron.node.Message;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import com.modcron.node.WaitCancelled;
import com.modcron.node.Triggerable;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestServices;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

/**
 * Guards against points without a time of their own written to InfluxDB twice: a stop or a deploy that
 * falls in the node's wait between two requests puts the message back into the inbox, and the node,
 * handling it again from the start, once wrote the first points a second time, at another time.
 */
class StoppedBetweenWritesTest {
  private static final Map<String, BlockingQueue<Message>> SEEN = new ConcurrentHashMap<>();

  /** What happens as the node is about to wait, before the engine's own wait begins; null: nothing. */
  private static volatile Consumer<NodeHost<?>> beforeTheWait;

  /** The threads of the handlers that are about to wait; their next park is the engine's wait. */
  private static final Set<Thread> WAITING = ConcurrentHashMap.newKeySet();

  private static BlockingQueue<Message> seen(String node) {
    return SEEN.computeIfAbsent(node, k -> new LinkedBlockingQueue<>());
  }

  /** The node as it is, on a host whose waits a test sees coming. */
  @NodeType(id = "influxdb-write-cut", name = "InfluxDB Write", category = "database")
  public static class Cut extends InfluxdbWrite {
    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
      return super.onMessage(in, watched(host));
    }

    @SuppressWarnings("unchecked")
    private static NodeHost<Config> watched(NodeHost<Config> host) {
      return (NodeHost<Config>)
          Proxy.newProxyInstance(
              Cut.class.getClassLoader(),
              new Class<?>[] {NodeHost.class},
              (proxy, method, args) -> {
                if (method.getName().equals("sleep")) {
                  Consumer<NodeHost<?>> first = beforeTheWait;
                  if (first != null) {
                    beforeTheWait = null;
                    first.accept(host);
                  }
                  WAITING.add(Thread.currentThread());
                }
                try {
                  return method.invoke(host, args);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
    }
  }

  @NodeType(id = "t-manual", name = "Manual")
  public static class Manual implements TriggerNode<Manual.Config>, Triggerable<Manual.Config> {
    public record Config(String note) {}

    @Override
    public void start(TriggerHost<Config> host) {}

    @Override
    public void trigger(TriggerHost<Config> host, JsonNode payload) {
      host.emit("out", host.newMessage(payload));
    }
  }

  @NodeType(id = "t-collect", name = "Collect", outputs = {})
  public static class Collect implements ProcessNode<Collect.Config> {
    public record Config(String note) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      seen(host.node().id()).add(in);
      return Outputs.none();
    }
  }

  /** A clock a test moves by hand. */
  private static final class HandClock extends Clock {
    private volatile Instant now = Instant.parse("2026-01-05T10:00:00Z");

    void pass(Duration d) {
      now = now.plus(d);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private final InMemoryConfigurationRepository configurations = new InMemoryConfigurationRepository();
  private final InMemoryInboxRepository inboxes = new InMemoryInboxRepository();
  private final InMemoryContextRepository contexts = new InMemoryContextRepository();
  private final HandClock clock = new HandClock();
  private FakeInflux influx;
  private TestServices services;
  private Engine engine;

  @BeforeEach
  void up() throws Exception {
    SEEN.clear();
    WAITING.clear();
    beforeTheWait = null;
    influx = FakeInflux.start();
    services = new TestServices().service("influx", influx.v2());
    engine = server();
    services.putInto(engine);
  }

  @AfterEach
  void down() {
    // not close(): it would drain, and a message a test leaves waiting holds that up for a minute
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    influx.close();
  }

  private Engine server() {
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Cut.class, Manual.class, Collect.class, InfluxdbService.class)
            .configurationRepository(configurations)
            .inboxRepository(inboxes)
            .contextRepository(contexts)
            .serviceCredentials(services.credentials())
            .clock(clock)
            .build();
    e.start();
    return e;
  }

  private static Node node(String id, String type, String config) {
    return new Node(id, null, id, type, FakeInflux.JSON.readTree(config.replace('\'', '"')), null, null);
  }

  private static Connection wire(String from, String output, String to) {
    return new Connection(from + "-" + output, new Connection.From(from, output), new Connection.To(to));
  }

  private void deploy(String config) {
    deploy(config, 1, "err");
  }

  /** @param errorsTo the node the error output goes to: "err", or "p" for a loop that tries again */
  private void deploy(String config, int workers, String errorsTo) {
    EngineSettings settings =
        new EngineSettings(null, 1, null, null, null, workers, null, null, null, null);
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f", namespace, "f", "",
                List.of(
                    node("m", "t-manual", "{}"),
                    new Node("p", null, "p", "influxdb-write-cut", node("p", "influxdb-write-cut", config).config(), settings, null),
                    node("got", "t-collect", "{}"),
                    node("err", "t-collect", "{}")),
                List.of(wire("m", "out", "p"), wire("p", "out", "got"), wire("p", "error", errorsTo)),
                List.of()));
    engine.configure().deploy("test");
  }

  private void send() {
    send(PAYLOAD);
  }

  private void send(String payload) {
    String namespace = engine.configure().draft().configuration().namespaces().getFirst().id();
    engine.operate().trigger(namespace, "m", FakeInflux.JSON.readTree(payload), null, null);
  }

  /** Until a handler is in the engine's wait: a cut before it is another case. */
  private void awaitTheWait() throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < end) {
      if (WAITING.stream()
          .map(Thread::getState)
          .anyMatch(s -> s == Thread.State.WAITING || s == Thread.State.TIMED_WAITING)) {
        return;
      }
      Thread.sleep(5);
    }
    throw new AssertionError("The node never waited; error output: " + seen("err"));
  }

  private void stopAndStart() {
    engine.shutdown(ShutdownMode.SOFT, Duration.ZERO);
    engine = server();
  }

  private Map<String, JsonNode> kept() {
    return engine.operate().context(Context.Level.NODE, "p");
  }

  /** 25 points in batches of 10: three requests. */
  private static String points(int count, boolean withTime) {
    return IntStream.range(0, count)
        .mapToObj(i -> "{\"celsius\":" + i + (withTime ? ",\"at\":" + (1_767_000_000_000L + i) : "") + "}")
        .collect(Collectors.joining(",", "[", "]"));
  }

  private static final String PAYLOAD = points(25, false);

  private static final String CONFIG = "{'service':'influx','measurement':'temperature','timeKey':'at','batchSize':10}";

  private static final String CHANGED = CONFIG.replace("'batchSize':10", "'batchSize':10,'resultPath':'payload.other'");

  private static final String WRITE = "/api/v2/write";

  /** Every request is taken, but the one with this number (from 1) is told once to wait. */
  private void waitsAtRequest(int number) {
    AtomicInteger asked = new AtomicInteger();
    influx.fake.override(
        "POST",
        WRITE,
        s ->
            asked.incrementAndGet() == number
                ? FakeInflux.v2Error(429, "too many requests", "slow down").header("Retry-After", "50")
                : Answer.status(204, ""));
  }

  /** The requests, as they arrived: the refused one too. */
  private int sends() {
    return influx.fake.seen("POST", WRITE).size();
  }

  @ParameterizedTest
  @ValueSource(strings = {"deploy", "stop"})
  void pointsThatWereWrittenAreNotWrittenAgainAndTheErrorSaysWhichWere(String cut) throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send();
    awaitTheWait();
    assertThat(sends()).isEqualTo(3);
    if (cut.equals("deploy")) {
      deploy(CHANGED);
    } else {
      stopAndStart();
    }
    Message err = seen("err").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("the message leaves by the error output; sent on: " + seen("got")).isNotNull();
    assertThat(err.error().what())
        .isEqualTo(
            "The node was stopped or changed, or it crashed, while it wrote the points: 20 of 25 points were"
                + " written. Points 21 to 25 were not written, and nothing was written again. If the server was"
                + " killed or the node crashed, more may have been written than counted: look at the bucket or"
                + " database first. To complete it, write only the rest of the points.");
    assertThat(sends()).as("nothing was written again").isEqualTo(3);
    assertThat(seen("got")).isEmpty();
    assertThat(kept()).isEmpty();
  }

  @Test
  void pointsWithATimeOfTheirOwnAreWrittenAgainFromTheStartAsTheyOverwriteThemselves() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send(points(25, true));
    awaitTheWait();
    assertThat(kept()).isEmpty();
    stopAndStart();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(sends()).as("the three before the stop, and all three again").isEqualTo(6);
  }

  @Test
  void oneTimeMissingAmongManyIsEnoughToRefuse() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send(points(24, true).replace("]", ",{\"celsius\":99}]"));
    awaitTheWait();
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS).error().what()).contains("20 of 25 points were written");
    assertThat(sends()).isEqualTo(3);
  }

  @Test
  void onePointLeftIsSaidAsOne() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send(points(21, false));
    awaitTheWait();
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS).error().what())
        .contains("20 of 21 points were written. Point 21 was not written, and nothing");
  }

  @Test
  void largeNumbersAreSaidWithASeparator() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG.replace("'batchSize':10", "'batchSize':1000"));
    send(points(2500, false));
    awaitTheWait();
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS).error().what())
        .contains("2,000 of 2,500 points were written. Points 2,001 to 2,500 were not written");
  }

  @Test
  void onePointWrittenIsSaidAsOne() throws Exception {
    waitsAtRequest(2);
    deploy(CONFIG.replace("'batchSize':10", "'batchSize':1"));
    send(points(3, false));
    awaitTheWait();
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS).error().what())
        .contains("1 of 3 points was written. Points 2 to 3 were not written");
  }

  @Test
  void aServiceThatCannotBeUsedAfterAStopDoesNotHideWhatWasWritten() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send();
    awaitTheWait();
    services.service("influx", new InfluxdbService(influx.base(), "v2", null, "acme", "metrics", false));
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS).error().what()).contains("20 of 25 points were written");
  }

  @Test
  void aCrashBetweenTwoRequestsThatTheEngineRetriesWritesNothingAgain() throws Exception {
    waitsAtRequest(3);
    beforeTheWait =
        host -> {
          throw new IllegalStateException("a crash between two requests");
        };
    deploy(CONFIG);
    send();
    Message err = seen("err").poll(30, TimeUnit.SECONDS);
    assertThat(err).as("sent on: " + seen("got")).isNotNull();
    assertThat(beforeTheWait).as("the crash happened").isNull();
    assertThat(err.error().what()).contains("or it crashed").contains("20 of 25 points were written");
    assertThat(sends()).isEqualTo(3);
    assertThat(kept()).isEmpty();
  }

  @Test
  void aStopThatCameBeforeTheWaitWritesNothingAgainAndTheNodeLogSaysHowMuchWasWritten() throws Exception {
    waitsAtRequest(3);
    AtomicReference<Thread> stop = new AtomicReference<>();
    beforeTheWait =
        host -> {
          stop.set(Thread.ofVirtual().start(() -> deploy(CHANGED)));
          untilTheStopHasBegun(host);
        };
    deploy(CONFIG);
    send();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).as("sent on: " + seen("got")).isNotNull();
    stop.get().join();
    assertThat(sends()).as("nothing was written again").isEqualTo(3);
    assertThat(engine.operate().log(new LogQuery(null, null, null, "p", null, 100, null)))
        .anyMatch(l -> l.text().contains("20 of 25 points were written") && l.text().endsWith(" so far"));
  }

  /** Asks the engine, on the handler's own thread, until it refuses as the node is being stopped. */
  private static void untilTheStopHasBegun(NodeHost<?> host) {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < end) {
      try {
        host.take("no such message");
        Thread.sleep(5);
      } catch (WaitCancelled stopping) {
        return;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  @Test
  void aFirstRequestThatWaitsIsMadeAfterAStopAsNothingWasWritten() throws Exception {
    waitsAtRequest(1);
    deploy(CONFIG);
    send();
    awaitTheWait();
    stopAndStart();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("error output: " + seen("err")).isNotNull();
    assertThat(sends()).as("the refused one and the three").isEqualTo(4);
  }

  @Test
  void aMessageALoopSendsBackAfterAResetIsWrittenAgainFromTheStart() throws Exception {
    // a reset leaves what was sent kept; the loop's delivery has a new id, so it is not taken for the cut one
    waitsAtRequest(3);
    deploy(CONFIG, 1, "p");
    send();
    awaitTheWait();
    engine.operate().perform("test", "p", "reset", null);
    Message got = seen("got").poll(30, TimeUnit.SECONDS);
    assertThat(got).isNotNull();
    // a refusal would go round the loop once more and end in the same number of sends
    assertThat(got.error() == null ? "" : got.error().what()).doesNotContain("points were written");
    assertThat(sends()).as("three more, as the loop asked").isEqualTo(6);
  }

  @Test
  void theEndOfOneMessageLeavesWhatIsKeptOfAnother() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG, 2, "err");
    send();
    awaitTheWait();
    send();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).as("the second message").isNotNull();
    assertThat(kept()).as("the first still waits").hasSize(1);
  }

  @Test
  void whatWasWrittenIsStillKnownAfterAStopOfMoreThanTheTimeItIsKept() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send();
    awaitTheWait();
    clock.pass(WrittenSoFar.KEPT.plusDays(1));
    stopAndStart();
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).isNotNull();
    assertThat(sends()).isEqualTo(3);
  }

  @Test
  void whatIsKeptOfAMessageThatNeverCameBackIsLetGoAfterTheTimeItIsKept() throws Exception {
    waitsAtRequest(3);
    deploy(CONFIG);
    send();
    awaitTheWait();
    engine.operate().perform("test", "p", "reset", null); // the message leaves by the error output
    assertThat(seen("err").poll(30, TimeUnit.SECONDS)).isNotNull();
    assertThat(kept()).hasSize(1);
    clock.pass(WrittenSoFar.KEPT.plusDays(1));
    send();
    assertThat(seen("got").poll(30, TimeUnit.SECONDS)).isNotNull();
    assertThat(kept()).isEmpty();
  }

  @Test
  void aRequestThatFailsLeavesNothingKept() {
    AtomicInteger asked = new AtomicInteger();
    influx.fake.override("POST", WRITE, s -> asked.incrementAndGet() == 1
        ? Answer.status(204, "") : FakeInflux.v2Error(400, "invalid", "partial write"));
    try (NodeHarness h = influx.write(Map.of("measurement", "temperature", "batchSize", 10), influx.v2()).start()) {
      h.send(PAYLOAD);
      assertThat(h.nextError().error().what()).contains("Points 1 to 10 were written before it");
      assertThat(h.context(Context.Level.NODE)).isEmpty();
    }
  }

  @Test
  void aFullContextIsSaidAndAllPointsAreWrittenAllTheSame() {
    waitsAtRequest(0);
    try (NodeHarness h =
        influx.write(Map.of("measurement", "temperature", "batchSize", 10), influx.v2()).contextBytes(1).start()) {
      h.send(PAYLOAD);
      h.next("out");
      assertThat(sends()).isEqualTo(3);
      assertThat(h.log()).anyMatch(l -> l.contains("could not be remembered"));
    }
  }

  @Test
  void aMessageThatIsWrittenWholeLeavesNothingKept() {
    waitsAtRequest(0);
    try (NodeHarness h = influx.write(Map.of("measurement", "temperature", "batchSize", 10), influx.v2()).start()) {
      h.send(PAYLOAD);
      h.next("out");
      assertThat(sends()).isEqualTo(3);
      assertThat(h.context(Context.Level.NODE)).isEmpty();
    }
  }
}
