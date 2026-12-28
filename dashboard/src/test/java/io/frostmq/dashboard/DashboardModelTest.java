package io.frostmq.dashboard;

import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class DashboardModelTest {
  private final DashboardModel model = new DashboardModel();

  private boolean apply(String topic, String payload) {
    return model.apply(topic, payload.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void deviceProjectionPreservesStatusAndUsesSiteIdentity() {
    assertTrue(apply("coldchain/site/sensor01/status", "online"));
    assertTrue(
        apply("coldchain/site/sensor01/telemetry", "{\"temp\":9.2,\"hum\":78.5,\"door\":1,\"ts\":1764000000123}"));
    assertEquals(1, model.onlineCount());
    assertEquals(1, model.criticalCount());
    assertEquals(9.2, model.devices().getFirst().temperature());
    assertEquals(1, model.devices().getFirst().door());
    assertTrue(apply("coldchain/other/sensor01/status", "offline"));
    assertEquals(2, model.devices().size());
    assertTrue(apply("coldchain/site/sensor01/status", "offline"));
    assertEquals(0, model.onlineCount());
    assertEquals(9.2, model.devices().getFirst().temperature());
  }

  @Test
  void olderTelemetryCannotOverwriteReadingsOrAdvanceTheirTimestamp() {
    String base = "coldchain/site/sensor01/";
    assertTrue(apply(base + "telemetry", "{\"temp\":7.1,\"hum\":78,\"door\":0,\"ts\":2000}"));
    assertTrue(apply(base + "status", "online"));
    assertFalse(apply(base + "telemetry", "{\"temp\":9.5,\"hum\":80,\"door\":1,\"ts\":1000}"));

    var device = model.devices().getFirst();
    assertEquals("online", device.status());
    assertEquals(2000, device.updated());
    assertEquals(7.1, device.temperature());
    assertEquals(78.0, device.humidity());
    assertEquals(0, device.door());
    assertTrue(apply(base + "telemetry", "{\"temp\":7.0,\"hum\":78,\"door\":0,\"ts\":3000}"));
    assertEquals(3000, model.devices().getFirst().updated());
  }

  @Test
  void temperatureIncidentStaysOpenInRecoveryBandUntilResolvedForTheSameSite() {
    String alert = "{\"rule\":\"temp-high\",\"site\":\"site\",\"device\":\"sensor01\",\"ts\":2000}";
    String telemetry = "coldchain/site/sensor01/telemetry";
    assertTrue(apply(telemetry, "{\"temp\":9.5,\"hum\":78,\"door\":0,\"ts\":1000}"));
    assertTrue(apply("coldchain/alerts/CRITICAL", alert));
    assertTrue(apply("coldchain/alerts/CRITICAL", alert));
    assertTrue(apply(telemetry, "{\"temp\":7.1,\"hum\":78,\"door\":0,\"ts\":3000,\"cooling\":true}"));
    assertEquals(0, model.criticalCount());
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply("coldchain/alerts/RESOLVED", alert.replace("\"site\":\"site\"", "\"site\":\"other\"")));
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply("coldchain/alerts/RESOLVED", alert.replace("2000", "4000")));
    assertEquals(0, model.activeTemperatureIncidentCount());
  }

  @Test
  void telemetryCanConfirmRecoveryWhenTheViewerMissedTheResolvedAlert() {
    assertTrue(apply("coldchain/alerts/CRITICAL",
        "{\"rule\":\"temp-high\",\"site\":\"site\",\"device\":\"sensor01\",\"ts\":1000}"));
    String telemetry = "coldchain/site/sensor01/telemetry";
    assertTrue(apply(telemetry, "{\"temp\":5.9,\"hum\":78,\"door\":0,\"ts\":2000,\"cooling\":true}"));
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply(telemetry, "{\"temp\":5.2,\"hum\":78,\"door\":0,\"ts\":3000,\"cooling\":false}"));
    assertEquals(0, model.activeTemperatureIncidentCount());
    assertEquals(1, model.alerts().size());
  }

  @Test
  void alertsAreNewestFirstAndBounded() {
    for (int i = 0; i < 1002; i++)
      assertTrue(apply("coldchain/alerts/WARNING",
          "{\"rule\":\"device-offline\",\"device\":\"sensor01\",\"ts\":" + i + "}"));
    assertEquals(1000, model.alerts().size());
    assertEquals(1001, model.alerts().getFirst().timestamp());
    assertEquals("WARNING", model.alerts().getFirst().severity());
  }

  @Test
  void invalidAndCommandMessagesDoNotCorruptState() {
    assertFalse(apply("coldchain/site/sensor01/cmd", "{\"power\":\"on\"}"));
    assertFalse(apply("coldchain/site/sensor01/telemetry", "{}"));
    assertFalse(apply("coldchain/site/sensor01/status", "broken"));
    assertFalse(apply("coldchain/alerts/CRITICAL", "{\"invalid\":true}"));
    assertTrue(model.devices().isEmpty());
    assertTrue(model.alerts().isEmpty());
  }

  @Test
  void sensorsAndIncidentsAreIndependentAndFollowDeviceConnectivity() {
    String base = "coldchain/site/sensor01/";
    assertTrue(apply(base + "status", "online"));
    String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":9,\"ts\":1000,\"intervalMs\":2000,\"alarmAbove\":8,\"recoverBelow\":6}";
    assertTrue(apply(base + "sensors/a/reading", reading));
    assertTrue(apply(base + "sensors/b/reading", reading.replace("\"a\"", "\"b\"").replace(":9,", ":10,")));
    assertEquals(2, model.criticalCount());
    String alert = "{\"rule\":\"temp-high\",\"site\":\"site\",\"device\":\"sensor01\",\"sensor\":\"a\",\"ts\":1000}";
    assertTrue(apply("coldchain/alerts/CRITICAL", alert));
    assertTrue(apply("coldchain/alerts/CRITICAL", alert.replace("\"a\"", "\"b\"")));
    assertTrue(apply("coldchain/alerts/RESOLVED", alert));
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply(base + "status", "offline"));
    assertTrue(model.sensors().stream().allMatch(s -> s.status().equals("offline")));
    assertEquals(0, model.criticalCount());
  }

  @Test
  void acceptsTelemetryWithOnlyConfiguredSensorTypes() {
    String topic = "coldchain/site/sensor01/telemetry";
    assertTrue(apply(topic, "{\"temp\":4.5,\"ts\":1000}"));
    assertEquals(4.5, model.devices().getFirst().temperature());
    assertNull(model.devices().getFirst().humidity());
    assertNull(model.devices().getFirst().door());
    assertTrue(apply(topic, "{\"hum\":75,\"door\":0,\"ts\":2000}"));
    assertNull(model.devices().getFirst().temperature());
    assertEquals(75, model.devices().getFirst().humidity());
  }

  @Test
  void sensorReadingCanRepairAnIncidentWhenResolvedAlertWasMissed() {
    String base = "coldchain/site/sensor01/";
    assertTrue(apply("coldchain/alerts/CRITICAL", "{\"rule\":\"sensor-high\",\"site\":\"site\",\"device\":\"sensor01\",\"sensor\":\"humidity\",\"ts\":1000}"));
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply(base + "sensors/humidity/reading", "{\"id\":\"humidity\",\"type\":\"humidity\",\"status\":\"online\",\"value\":79,\"ts\":2000,\"intervalMs\":2000,\"alarmAbove\":85,\"recoverBelow\":80}"));
    assertEquals(0, model.activeTemperatureIncidentCount());
  }

  @Test
  void inventoryRemovesStaleRetainedSensorsAndPreventsTheirReturn() {
    String base = "coldchain/site/sensor01/";
    String stale = "{\"id\":\"old\",\"type\":\"humidity\",\"status\":\"online\",\"value\":80,\"ts\":1000,\"intervalMs\":2000}";
    assertTrue(apply(base + "sensors/old/reading", stale));
    assertEquals(1, model.sensors().size());
    assertTrue(apply(base + "telemetry", "{\"sensorReadings\":true,\"sensorIds\":[\"new\"],\"ts\":2000}"));
    assertTrue(model.sensors().isEmpty());
    assertFalse(apply(base + "sensors/old/reading", stale));
    assertTrue(model.sensors().isEmpty());
    assertTrue(apply(base + "sensors/new/reading", stale.replace("\"old\"", "\"new\"")));
    assertEquals("new", model.sensors().getFirst().id());
  }

  @Test
  void staleSensorRecoveryCannotClearNewerIncident() {
    String topic = "coldchain/site/sensor01/sensors/a/reading";
    assertTrue(apply("coldchain/alerts/CRITICAL", "{\"rule\":\"temp-high\",\"site\":\"site\",\"device\":\"sensor01\",\"sensor\":\"a\",\"ts\":2000}"));
    String reading = "{\"id\":\"a\",\"type\":\"temperature\",\"status\":\"online\",\"value\":5,\"ts\":1000,\"intervalMs\":2000,\"alarmAbove\":8,\"recoverBelow\":6}";
    assertTrue(apply(topic, reading));
    assertEquals(1, model.activeTemperatureIncidentCount());
    assertTrue(apply(topic, reading.replace("1000", "3000")));
    assertEquals(0, model.activeTemperatureIncidentCount());
  }
}
