package io.frostmq.demo;

import com.google.gson.JsonParser;
import io.frostmq.broker.*;
import io.frostmq.client.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.List;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class IndependentSensorsTest {
  @TempDir Path temp;

  @Test void validatesConfiguration() throws Exception {
    Path file = temp.resolve("sensors.json");
    Files.writeString(file, """
        [{"id":"a","type":"temperature","intervalMs":200,"baseline":3},
         {"id":"b","type":"temperature","enabled":false}]
        """);
    var sensors = SensorConfig.load(file);
    assertEquals(2, sensors.size());
    assertEquals(200, sensors.get(0).intervalMs());
    assertFalse(sensors.get(1).enabled());
    assertEquals(8, sensors.get(0).alarmAbove());
    assertThrows(IllegalArgumentException.class,
        () -> new SensorConfig("bad", "humidity", true, 1000, 70, 80.0, 80.0));
    Files.writeString(file, """
        [{"id":"a","type":"door"},{"id":"a","type":"door"}]
        """);
    assertThrows(IllegalArgumentException.class, () -> SensorConfig.load(file));
    assertThrows(IllegalArgumentException.class, () -> new SensorConfig("+", "door", true, 2000, 0));
  }

  @Test @Timeout(20)
  void separateDevicesAndSensorsPublishIndependently() throws Exception {
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      var sensors = List.of(new SensorConfig("fast", "temperature", true, 200, 3),
          new SensorConfig("disabled", "humidity", false, 500, 70));
      try (var viewer = new BlockingMqttClient();
          var first = new DeviceSimulator("127.0.0.1", broker.port(), "site", List.of("sensor01"), "frostmq-demo", sensors);
          var second = new DeviceSimulator("127.0.0.1", broker.port(), "site", List.of("sensor02"), "frostmq-demo", sensors)) {
        var messages = new LinkedBlockingQueue<String>();
        viewer.connect(new ConnectOptions("127.0.0.1", broker.port(), "independent-viewer", "viewer", "frostmq-demo"));
        viewer.subscribe("coldchain/site/+/sensors/+/reading", 1,
            (topic, payload, qos, retained) -> messages.add(topic + "=" + new String(payload, StandardCharsets.UTF_8)));
        first.start();
        second.start();
        boolean firstFast = false, firstDisabled = false, secondFast = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!firstFast || !firstDisabled || !secondFast) && System.nanoTime() < deadline) {
          String message = messages.poll(500, TimeUnit.MILLISECONDS);
          if (message == null) continue;
          var json = JsonParser.parseString(message.substring(message.indexOf('=') + 1)).getAsJsonObject();
          if (message.contains("/sensor01/sensors/fast/")) {
            firstFast = true;
            assertEquals("online", json.get("status").getAsString());
            assertEquals(200, json.get("intervalMs").getAsInt());
          }
          if (message.contains("/sensor01/sensors/disabled/")) {
            firstDisabled = true;
            assertEquals("disabled", json.get("status").getAsString());
            assertFalse(json.has("value"));
          }
          secondFast |= message.contains("/sensor02/sensors/fast/");
        }
        assertTrue(firstFast && firstDisabled && secondFast);
        first.close();
        messages.clear();
        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        boolean stillRunning = false;
        while (!stillRunning && System.nanoTime() < deadline) {
          String message = messages.poll(500, TimeUnit.MILLISECONDS);
          stillRunning = message != null && message.contains("/sensor02/sensors/fast/");
        }
        assertTrue(stillRunning, "Stopping one device must not stop another");
      }
    }
  }

  @Test @Timeout(15)
  void ruleEnginePublishesSeparateSensorAlertsAndArchivesIds() throws Exception {
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      Path csv = temp.resolve("sensor-alerts.csv");
      try (var viewer = new BlockingMqttClient(); var device = new BlockingMqttClient();
          var engine = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", csv)) {
        var alerts = new LinkedBlockingQueue<String>();
        viewer.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor-alert-viewer", "viewer", "frostmq-demo"));
        viewer.subscribe("coldchain/alerts/+", 1, (t, p, q, r) -> alerts.add(new String(p, StandardCharsets.UTF_8)));
        engine.start();
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        for (String id : List.of("a", "b")) {
          String reading = "{\"id\":\"" + id + "\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"alarmAbove\":8,\"recoverBelow\":6}";
          device.publish("coldchain/site/sensor01/sensors/" + id + "/reading", reading.getBytes(StandardCharsets.UTF_8), 1, false);
        }
        var ids = new java.util.HashSet<String>();
        for (int i = 0; i < 2; i++) {
          String alert = alerts.poll(5, TimeUnit.SECONDS);
          assertNotNull(alert);
          ids.add(JsonParser.parseString(alert).getAsJsonObject().get("sensor").getAsString());
        }
        assertEquals(java.util.Set.of("a", "b"), ids);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while ((!Files.readString(csv).contains("\"a\"") || !Files.readString(csv).contains("\"b\"")) && System.nanoTime() < deadline)
          Thread.sleep(20);
        assertTrue(Files.readString(csv).contains(",sensor\n"));
        assertTrue(Files.readString(csv).contains("\"a\""));
        assertTrue(Files.readString(csv).contains("\"b\""));
      }
    }
  }

  @Test @Timeout(15)
  void legacyCsvKeepsHeaderAndRecordsSensorIdentity() throws Exception {
    Path csv = temp.resolve("legacy.csv");
    Files.writeString(csv, "ts,severity,rule,site,device,value\n");
    try (var broker = new BrokerServer(0, new AuthService(Path.of("../users.json"), Path.of("../acl.json")))) {
      broker.start();
      try (var engine = new RuleEngine("127.0.0.1", broker.port(), "frostmq-demo", csv);
          var device = new BlockingMqttClient()) {
        engine.start();
        device.connect(new ConnectOptions("127.0.0.1", broker.port(), "sensor01", "sensor01", "frostmq-demo"));
        String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"alarmAbove\":8,\"recoverBelow\":6}";
        device.publish("coldchain/site/sensor01/sensors/a/reading", reading.getBytes(StandardCharsets.UTF_8), 1, false);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!Files.readString(csv).contains("\"sensor01/a\"") && System.nanoTime() < deadline)
          Thread.sleep(20);
        String contents = Files.readString(csv);
        assertTrue(contents.startsWith("ts,severity,rule,site,device,value\n"));
        assertTrue(contents.contains("\"sensor01/a\""));
      }
    }
  }
}
