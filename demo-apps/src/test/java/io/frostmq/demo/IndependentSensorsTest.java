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
}
