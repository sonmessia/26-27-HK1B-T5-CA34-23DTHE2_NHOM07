package io.frostmq.demo;

import com.google.gson.*;
import io.frostmq.broker.*;
import io.frostmq.client.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class IncidentRecoveryTest {
  @TempDir Path temp;
  private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }

  private static void reading(BlockingMqttClient device, String id, String type, double value) throws Exception {
    double high = type.equals("temperature") ? 8 : 85;
    double low = type.equals("temperature") ? 6 : 80;
    String payload = "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"status\":\"online\","
        + "\"value\":" + value + ",\"alarmAbove\":" + high + ",\"recoverBelow\":" + low + ",\"cooling\":true}";
    device.publish("coldchain/site/sensor01/sensors/" + id + "/reading", bytes(payload), 1, false);
  }

  private static String next(BlockingQueue<String> events) throws Exception {
    String result = events.poll(5, TimeUnit.SECONDS);
    assertNotNull(result, "Expected an MQTT event");
    return result;
  }

  @Test @Timeout(30)
  void restartRestoresIndependentIncidentsAndCoordinatesCooling() throws Exception {
    Path state = temp.resolve("incidents.json");
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      try (var viewer = new BlockingMqttClient(); var device = new BlockingMqttClient()) {
        var events = new LinkedBlockingQueue<String>();
        viewer.connect(new ConnectOptions("127.0.0.1", broker.port(), "recovery-viewer", "viewer", "frostmq-demo"));
        viewer.subscribe("coldchain/alerts/+", 1, (t, p, q, r) -> events.add(t + "=" + new String(p, StandardCharsets.UTF_8)));
        viewer.subscribe("coldchain/site/sensor01/cmd", 1, (t, p, q, r) -> events.add("cmd=" + new String(p, StandardCharsets.UTF_8)));
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        try (var first = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", temp.resolve("first.csv"), state)) {
          first.start();
          reading(device, "a", "temperature", 9);
          reading(device, "b", "temperature", 10);
          reading(device, "h", "humidity", 90);
          Set<String> observed = new HashSet<>();
          for (int i = 0; i < 5; i++) observed.add(next(events));
          assertEquals(3, observed.stream().filter(e -> e.startsWith("coldchain/alerts/CRITICAL")).count());
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
          while ((!Files.exists(state) || !Files.readString(state).contains("\"pending\":[]"))
              && System.nanoTime() < deadline) Thread.sleep(20);
          assertTrue(Files.readString(state).contains("\"pending\":[]"));
        }
        events.clear();
        try (var restarted = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", temp.resolve("second.csv"), state)) {
          restarted.start();
          reading(device, "b", "temperature", 7);
          assertNull(events.poll(400, TimeUnit.MILLISECONDS), "Hysteresis should remain active after restart");
          reading(device, "a", "temperature", 5);
          String resolvedA = next(events);
          assertTrue(resolvedA.startsWith("coldchain/alerts/RESOLVED"));
          assertEquals("a", JsonParser.parseString(resolvedA.substring(resolvedA.indexOf('=') + 1)).getAsJsonObject().get("sensor").getAsString());
          assertNull(events.poll(300, TimeUnit.MILLISECONDS), "Cooling must stay on while b is active");
          reading(device, "h", "humidity", 75);
          String resolvedH = next(events);
          assertEquals("h", JsonParser.parseString(resolvedH.substring(resolvedH.indexOf('=') + 1)).getAsJsonObject().get("sensor").getAsString());
          reading(device, "b", "temperature", 5);
          String resolvedB = next(events);
          assertEquals("b", JsonParser.parseString(resolvedB.substring(resolvedB.indexOf('=') + 1)).getAsJsonObject().get("sensor").getAsString());
          assertEquals("cmd={\"power\":\"off\"}", next(events));
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
          while (!Files.readString(state).contains("\"pending\":[]") && System.nanoTime() < deadline)
            Thread.sleep(20);
          assertTrue(Files.readString(state).contains("\"pending\":[]"));
        }
        events.clear();
        try (var third = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", temp.resolve("third.csv"), state)) {
          third.start();
          reading(device, "h", "humidity", 75);
          assertNull(events.poll(400, TimeUnit.MILLISECONDS), "Resolved incidents must remain resolved");
        }
      }
    }
  }

  @Test @Timeout(15)
  void pendingOutputIsReplayedAfterRestart() throws Exception {
    Path path = temp.resolve("outbox.json");
    var alert = new ColdChainRules.Alert("temp-high", "sensor01", 9.0, 123, "site", "a");
    var emission = new ColdChainRules.Emission("coldchain/alerts/CRITICAL", new Gson().toJson(alert), alert);
    try (var store = new IncidentStore(path)) {
      store.save(new ColdChainRules.Snapshot(Map.of("site/sensor01/a", true), Set.of("site/sensor01/a")), List.of(emission));
    }
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      try (var viewer = new BlockingMqttClient()) {
        var events = new LinkedBlockingQueue<String>();
        viewer.connect(new ConnectOptions("127.0.0.1", broker.port(), "outbox-viewer", "viewer", "frostmq-demo"));
        viewer.subscribe("coldchain/alerts/+", 1, (t, p, q, r) -> events.add(new String(p, StandardCharsets.UTF_8)));
        try (var engine = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", temp.resolve("replay.csv"), path)) {
          engine.start();
          assertEquals("a", JsonParser.parseString(next(events)).getAsJsonObject().get("sensor").getAsString());
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
          while (System.nanoTime() < deadline && !Files.readString(path).contains("\"pending\":[]")) Thread.sleep(20);
          assertTrue(Files.readString(path).contains("\"pending\":[]"));
        }
        assertTrue(Files.readString(temp.resolve("replay.csv")).contains("\"a\""));
      }
    }
  }

  @Test
  void invalidStateAndConcurrentWritersFailSafely() throws Exception {
    Path path = temp.resolve("locked.json");
    try (var first = new IncidentStore(path)) {
      assertThrows(IOException.class, () -> new IncidentStore(path));
    }
    Files.writeString(path, "{broken");
    try (var store = new IncidentStore(path)) {
      assertThrows(IOException.class, store::load);
    }
    assertEquals("{broken", Files.readString(path));
  }

  private Process startEngine(int port, Path state, Path csv, Path log) throws Exception {
    String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-cp", classpath, "io.frostmq.demo.RuleEngine", "--port", Integer.toString(port),
        "--alerts", csv.toString(), "--state", state.toString()).redirectErrorStream(true)
        .redirectOutput(log.toFile()).start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline && process.isAlive() && !Files.readString(log).contains("Rule engine ready"))
      Thread.sleep(20);
    if (!process.isAlive() || !Files.readString(log).contains("Rule engine ready")) {
      process.destroyForcibly();
      fail("Engine did not start: " + Files.readString(log));
    }
    return process;
  }

  @Test @Timeout(25)
  void incidentSurvivesForcedProcessTermination() throws Exception {
    Path state = temp.resolve("process-state.json");
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      try (var viewer = new BlockingMqttClient(); var device = new BlockingMqttClient()) {
        var alerts = new LinkedBlockingQueue<String>();
        viewer.connect(new ConnectOptions("127.0.0.1", broker.port(), "process-viewer", "viewer", "frostmq-demo"));
        viewer.subscribe("coldchain/alerts/+", 1, (t, p, q, r) -> alerts.add(t + "=" + new String(p, StandardCharsets.UTF_8)));
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        Process first = startEngine(broker.port(), state, temp.resolve("first-process.csv"), temp.resolve("first-process.log"));
        try {
          reading(device, "a", "temperature", 9);
          assertTrue(next(alerts).startsWith("coldchain/alerts/CRITICAL"));
          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
          while ((!Files.exists(state) || !Files.readString(state).contains("\"pending\":[]")) && System.nanoTime() < deadline)
            Thread.sleep(20);
          assertTrue(Files.readString(state).contains("\"pending\":[]"));
        } finally {
          first.destroyForcibly();
          assertTrue(first.waitFor(5, TimeUnit.SECONDS));
        }
        Process second = startEngine(broker.port(), state, temp.resolve("second-process.csv"), temp.resolve("second-process.log"));
        try {
          reading(device, "a", "temperature", 5);
          String resolved = next(alerts);
          assertTrue(resolved.startsWith("coldchain/alerts/RESOLVED"));
          assertEquals("a", JsonParser.parseString(resolved.substring(resolved.indexOf('=') + 1)).getAsJsonObject().get("sensor").getAsString());
        } finally {
          second.destroy();
          if (!second.waitFor(5, TimeUnit.SECONDS)) second.destroyForcibly();
        }
      }
    }
  }

  @Test @Timeout(25)
  void pendingOutputWaitsForBrokerAfterUnavailableStartup() throws Exception {
    Path state = temp.resolve("delayed.json"), csv = temp.resolve("delayed.csv");
    var alert = new ColdChainRules.Alert("temp-high", "sensor01", 9.0, 123, "site", "a");
    var emission = new ColdChainRules.Emission("coldchain/alerts/CRITICAL", new Gson().toJson(alert), alert);
    try (var store = new IncidentStore(state)) {
      store.save(new ColdChainRules.Snapshot(Map.of("site/sensor01/a", true), Set.of("site/sensor01/a")), List.of(emission));
    }
    var auth = new AuthService(Path.of("../users.json"), Path.of("../acl.json"));
    int port;
    try (var seed = new BrokerServer(0, auth)) { seed.start(); port = seed.port(); }
    try (var engine = new RuleEngine("127.0.0.1", port, "frostmq-demo", csv, state);
        var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var starting = executor.submit(() -> { engine.start(); return null; });
      Thread.sleep(500);
      try (var broker = new BrokerServer(port, auth)) {
        broker.start();
        starting.get(12, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!Files.exists(csv) || !Files.readString(csv).contains("\"a\"") ||
            !Files.readString(state).contains("\"pending\":[]")) && System.nanoTime() < deadline)
          Thread.sleep(20);
        assertTrue(Files.readString(csv).contains("\"a\""));
        assertTrue(Files.readString(state).contains("\"pending\":[]"));
      }
    }
  }

  @Test @Timeout(25)
  void processExitsUnsuccessfullyWhenStateWriteFails() throws Exception {
    Path directory = Files.createDirectory(temp.resolve("state-dir"));
    Path state = directory.resolve("state.json");
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      try (var device = new BlockingMqttClient()) {
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        Path log = temp.resolve("write-failure.log");
        Process process = startEngine(broker.port(), state, temp.resolve("failure.csv"), log);
        try {
          Files.move(directory, temp.resolve("moved-state-dir"));
          reading(device, "a", "temperature", 9);
          assertTrue(process.waitFor(10, TimeUnit.SECONDS), "Engine remained running after storage failure");
          assertNotEquals(0, process.exitValue(), Files.readString(log));
          assertTrue(Files.readString(log).contains("incident state or archive could not be written"));
        } finally {
          if (process.isAlive()) process.destroyForcibly();
        }
      }
    }
  }

  @Test @Timeout(15)
  void unexpectedWorkerExceptionCompletesTerminationAndReleasesState() throws Exception {
    Path state = temp.resolve("unchecked-state.json");
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      var delegate = new BlockingMqttClient();
      MqttClient failingClient = new MqttClient() {
        public void connect(ConnectOptions options) throws MqttException { delegate.connect(options); }
        public void publish(String topic, byte[] payload, int qos, boolean retain) { throw new IllegalStateException("publish failure"); }
        public int subscribe(String filter, int qos, MessageListener listener) throws MqttException { return delegate.subscribe(filter, qos, listener); }
        public void unsubscribe(String filter) throws MqttException { delegate.unsubscribe(filter); }
        public void setConnectionListener(ConnectionListener listener) { delegate.setConnectionListener(listener); }
        public void disconnect() { delegate.disconnect(); }
      };
      var options = new ConnectOptions("127.0.0.1", broker.port(), "unchecked-engine", "engine", "frostmq-demo");
      try (var engine = new RuleEngine(failingClient, options, temp.resolve("unchecked.csv"), state);
           var device = new BlockingMqttClient()) {
        engine.start();
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        reading(device, "a", "temperature", 9);
        var error = assertThrows(ExecutionException.class, () -> engine.termination().toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, error.getCause());
        try (var reopened = new IncidentStore(state)) {
          assertFalse(reopened.load().pending().isEmpty());
        }
      }
    }
  }
}
