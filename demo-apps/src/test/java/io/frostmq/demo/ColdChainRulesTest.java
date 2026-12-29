package io.frostmq.demo;

import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class ColdChainRulesTest {
  private final ColdChainRules rules = new ColdChainRules();

  private java.util.List<ColdChainRules.Emission> temp(double value) {
    return rules.onMessage("coldchain/site/sensor01/telemetry",
        ("{\"temp\":" + value + "}").getBytes(StandardCharsets.UTF_8), false);
  }

  @Test
  void strictThresholdsAndHysteresis() {
    assertTrue(temp(8.0).isEmpty());
    var firing = temp(8.01);
    assertEquals("coldchain/alerts/CRITICAL", firing.getFirst().topic());
    assertEquals("{\"power\":\"on\"}", firing.get(1).payload());
    assertTrue(temp(9.0).isEmpty());
    assertTrue(temp(7.0).isEmpty());
    assertTrue(temp(6.0).isEmpty());
    var resolved = temp(5.99);
    assertEquals("coldchain/alerts/RESOLVED", resolved.getFirst().topic());
    assertEquals("{\"power\":\"off\"}", resolved.get(1).payload());
    assertTrue(temp(4.0).isEmpty());
    assertEquals(2, temp(9.0).size());
  }

  @Test
  void freshEngineRecoversCoolingAndRetriesOffWithoutRepeatingResolved() {
    String telemetry = "coldchain/site/sensor01/telemetry";
    assertTrue(rules.onMessage(telemetry, "{\"temp\":7.1,\"cooling\":true}".getBytes(StandardCharsets.UTF_8), false)
        .isEmpty());
    byte[] cooling = "{\"temp\":5.9,\"cooling\":true}".getBytes(StandardCharsets.UTF_8);
    var resolved = rules.onMessage(telemetry, cooling, false);
    assertEquals("coldchain/alerts/RESOLVED", resolved.getFirst().topic());
    assertEquals("{\"power\":\"off\"}", resolved.get(1).payload());
    assertEquals(java.util.List.of(resolved.get(1)), rules.onMessage(telemetry, cooling, false));
    assertTrue(rules.onMessage(telemetry, "{\"temp\":5.8,\"cooling\":false}".getBytes(StandardCharsets.UTF_8), false)
        .isEmpty());
  }

  @Test
  void retainedStartupAndMalformedPayloadsAreIgnored() {
    assertTrue(
        rules.onMessage("coldchain/site/sensor01/telemetry", "{\"temp\":9}".getBytes(StandardCharsets.UTF_8), true)
            .isEmpty());
    assertEquals(2, temp(9).size());
    assertTrue(
        rules.onMessage("coldchain/site/sensor01/status", "offline".getBytes(StandardCharsets.UTF_8), true).isEmpty());
    assertTrue(
        rules.onMessage("coldchain/site/sensor01/telemetry", "{}".getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertTrue(temp(Double.NaN).isEmpty());
  }

  @Test
  void sitesAreIndependentAndOfflineAlwaysWarns() {
    assertEquals(2, temp(9).size());
    assertEquals(2,
        rules.onMessage("coldchain/other/sensor01/telemetry", "{\"temp\":9}".getBytes(StandardCharsets.UTF_8), false)
            .size());
    var warning = rules.onMessage("coldchain/site/sensor01/status", "offline".getBytes(StandardCharsets.UTF_8), false);
    assertEquals("coldchain/alerts/WARNING", warning.getFirst().topic());
    assertEquals("device-offline", warning.getFirst().alert().rule());
  }

  private java.util.List<ColdChainRules.Emission> sensor(String id, String type, double value, double high, double low) {
    String json = "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"status\":\"online\",\"value\":"
        + value + ",\"alarmAbove\":" + high + ",\"recoverBelow\":" + low + "}";
    return rules.onMessage("coldchain/site/sensor01/sensors/" + id + "/reading", json.getBytes(StandardCharsets.UTF_8), false);
  }

  @Test
  void independentSensorAlertsCoordinateSharedCooling() {
    assertEquals("a", sensor("a", "temperature", 9, 8, 6).getFirst().alert().sensor());
    assertEquals("b", sensor("b", "temperature", 10, 8, 6).getFirst().alert().sensor());
    var firstRecovery = sensor("a", "temperature", 5, 8, 6);
    assertEquals(1, firstRecovery.size());
    assertEquals("a", firstRecovery.getFirst().alert().sensor());
    var secondRecovery = sensor("b", "temperature", 5, 8, 6);
    assertEquals(2, secondRecovery.size());
    assertEquals("{\"power\":\"off\"}", secondRecovery.get(1).payload());
    assertEquals("sensor-high", sensor("humidity", "humidity", 90, 85, 80).getFirst().alert().rule());
    assertEquals("coldchain/alerts/RESOLVED", sensor("humidity", "humidity", 75, 85, 80).getFirst().topic());
    assertTrue(rules.onMessage("coldchain/site/sensor01/telemetry", "{\"temp\":9,\"sensorReadings\":true}".getBytes(StandardCharsets.UTF_8), false).isEmpty());
  }

  @Test
  void peerAboveRecoveryPreventsPrematureOffAfterRestart() {
    String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":5,\"alarmAbove\":8,\"recoverBelow\":6,\"cooling\":true,\"temperaturePeersAboveRecovery\":{\"a\":false,\"b\":true}}";
    assertTrue(rules.onMessage("coldchain/site/sensor01/sensors/a/reading", reading.getBytes(StandardCharsets.UTF_8), false).isEmpty());
  }

  @Test
  void activeSensorRetriesCoolingAfterActuatorRestart() {
    String topic = "coldchain/site/sensor01/sensors/a/reading";
    String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"alarmAbove\":8,\"recoverBelow\":6,\"cooling\":false}";
    assertEquals(2, rules.onMessage(topic, reading.getBytes(StandardCharsets.UTF_8), false).size());
    var retried = rules.onMessage(topic, reading.getBytes(StandardCharsets.UTF_8), false);
    assertEquals(1, retried.size());
    assertEquals("{\"power\":\"on\"}", retried.getFirst().payload());
    assertTrue(rules.onMessage(topic, reading.replace("\"cooling\":false", "\"cooling\":true")
        .getBytes(StandardCharsets.UTF_8), false).isEmpty());
  }

  @Test
  void removingSensorResolvesItsIncidentAndKeepsOtherCoolingActive() {
    sensor("a", "temperature", 9, 8, 6);
    sensor("b", "temperature", 9, 8, 6);
    byte[] inventory = "{\"sensorReadings\":true,\"sensorIds\":[\"b\"],\"temperaturePeersAboveRecovery\":{\"b\":true}}".getBytes(StandardCharsets.UTF_8);
    var events = rules.onMessage("coldchain/site/sensor01/telemetry", inventory, false);
    assertEquals(1, events.size());
    assertEquals("a", events.getFirst().alert().sensor());
    assertEquals("coldchain/alerts/RESOLVED", events.getFirst().topic());
    assertTrue(rules.onMessage("coldchain/site/sensor01/telemetry", inventory, false).isEmpty());
    assertEquals(2, sensor("b", "temperature", 5, 8, 6).size());
  }

  @Test
  void sensorWithoutActuatorAlertsWithoutSendingCoolingCommands() {
    String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"alarmAbove\":8,\"recoverBelow\":6,\"cooling\":false,\"actuator\":false}";
    var events = rules.onMessage("coldchain/site/sensor03/sensors/a/reading", reading.getBytes(StandardCharsets.UTF_8), false);
    assertEquals(1, events.size());
    assertEquals("coldchain/alerts/CRITICAL", events.getFirst().topic());
    assertTrue(rules.onMessage("coldchain/site/sensor03/sensors/a/reading", reading.getBytes(StandardCharsets.UTF_8), false).isEmpty());
  }

  @Test
  void malformedPeersNeverCommitPartialIncidentChanges() {
    sensor("a", "temperature", 9, 8, 6);
    var before = rules.snapshot();
    String base = "coldchain/site/sensor01/";
    String invalidPeers = "\"temperaturePeersAboveRecovery\":{\"b\":null}";
    String recovery = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":5,\"alarmAbove\":8,\"recoverBelow\":6," + invalidPeers + "}";
    assertTrue(rules.onMessage(base + "sensors/a/reading", recovery.getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertEquals(before, rules.snapshot());
    String disabled = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"disabled\"," + invalidPeers + "}";
    assertTrue(rules.onMessage(base + "sensors/a/reading", disabled.getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertEquals(before, rules.snapshot());
    String inventory = "{\"sensorReadings\":true,\"sensorIds\":[]," + invalidPeers + "}";
    assertTrue(rules.onMessage(base + "telemetry", inventory.getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertEquals(before, rules.snapshot());
    var recovered = sensor("a", "temperature", 5, 8, 6);
    assertEquals("coldchain/alerts/RESOLVED", recovered.getFirst().topic());
  }

  @Test
  void emptyTopicLevelsNeverCreateIncidentsOrAlerts() {
    byte[] telemetry = "{\"temp\":9}".getBytes(StandardCharsets.UTF_8);
    byte[] reading = "{\"id\":\"\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"alarmAbove\":8,\"recoverBelow\":6}".getBytes(StandardCharsets.UTF_8);
    assertTrue(rules.onMessage("coldchain//sensor01/telemetry", telemetry, false).isEmpty());
    assertTrue(rules.onMessage("coldchain/site//telemetry", telemetry, false).isEmpty());
    assertTrue(rules.onMessage("coldchain/site/sensor01/sensors//reading", reading, false).isEmpty());
    assertTrue(rules.onMessage("coldchain//sensor01/status", "offline".getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertTrue(rules.snapshot().firing().isEmpty());
    assertTrue(rules.onMessage("coldchain/site/sensor01/telemetry", "{}".getBytes(StandardCharsets.UTF_8), false).isEmpty());
    assertEquals(2, temp(9).size());
  }
}
