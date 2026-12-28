package io.frostmq.dashboard;

import com.google.gson.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * UI-independent projection, mutated only on the JavaFX application thread in
 * the app.
 */
public final class DashboardModel {
  public record Device(String site, String id, String status, Double temperature, Double humidity,
      Integer door, long updated) {
  }

  public record Sensor(String site, String device, String id, String type, String status, Double value,
      long updated, Double alarmAbove, Double recoverBelow, long intervalMs, Double baseline) {}

  public record Alert(String severity, String rule, String site, String device, String sensor, Double value, long timestamp) {
  }

  private final Map<String, Sensor> sensors = new LinkedHashMap<>();
  private final Map<String, Set<String>> sensorInventories = new HashMap<>();
  private final Map<String, Device> devices = new LinkedHashMap<>();
  private final ArrayDeque<Alert> alerts = new ArrayDeque<>();
  private final Set<String> activeTemperatureIncidents = new HashSet<>();
  private final Map<String, Long> incidentTimes = new HashMap<>();

  public List<Device> devices() {
    return List.copyOf(devices.values());
  }

  public List<Sensor> sensors() {
    return sensors.values().stream().map(sensor -> {
      Device device = devices.get(sensor.site() + "/" + sensor.device());
      String status = device == null || !device.status().equals("online") ? "offline" : sensor.status();
      return new Sensor(sensor.site(), sensor.device(), sensor.id(), sensor.type(), status, sensor.value(),
          sensor.updated(), sensor.alarmAbove(), sensor.recoverBelow(), sensor.intervalMs(), sensor.baseline());
    }).toList();
  }

  public List<Alert> alerts() {
    return List.copyOf(alerts);
  }

  public long onlineCount() {
    return devices.values().stream().filter(d -> d.status().equals("online")).count();
  }

  public long criticalCount() {
    long sensorCount = sensors().stream().filter(s -> s.status().equals("online") && s.value() != null
        && s.alarmAbove() != null && s.value() > s.alarmAbove()).count();
    long legacyCount = devices.values().stream().filter(d -> sensors.values().stream()
        .noneMatch(s -> s.site().equals(d.site()) && s.device().equals(d.id())))
        .filter(d -> d.temperature() != null && d.temperature() > 8).count();
    return sensorCount + legacyCount;
  }

  public int activeTemperatureIncidentCount() {
    return activeTemperatureIncidents.size();
  }

  public boolean apply(String topic, byte[] payload) {
    String[] parts = topic.split("/", -1);
    if (parts.length < 3 || !parts[0].equals("coldchain"))
      return false;
    String text = new String(payload, StandardCharsets.UTF_8);
    try {
      if (parts.length == 3 && parts[1].equals("alerts")) {
        JsonObject json = JsonParser.parseString(text).getAsJsonObject();
        String severity = parts[2];
        if (!Set.of("CRITICAL", "WARNING", "RESOLVED").contains(severity))
          return false;
        var alert = new Alert(severity, json.get("rule").getAsString(),
            json.has("site") ? json.get("site").getAsString() : "",
            json.get("device").getAsString(), json.has("sensor") ? json.get("sensor").getAsString() : null,
            number(json, "value"), json.get("ts").getAsLong());
        alerts.addFirst(alert);
        if (alert.rule().equals("temp-high") || alert.rule().equals("sensor-high")) {
          String key = alert.site() + "/" + alert.device() + (alert.sensor() == null ? "" : "/" + alert.sensor());
          if (alert.timestamp() >= incidentTimes.getOrDefault(key, Long.MIN_VALUE)) {
            switch (severity) {
              case "CRITICAL" -> activeTemperatureIncidents.add(key);
              case "RESOLVED" -> activeTemperatureIncidents.remove(key);
            }
            incidentTimes.put(key, alert.timestamp());
          }
        }
        while (alerts.size() > 1000)
          alerts.removeLast();
        return true;
      }
      if (parts.length == 6 && parts[3].equals("sensors") && parts[5].equals("reading")) {
        JsonObject json = JsonParser.parseString(text).getAsJsonObject();
        if (!parts[4].equals(json.get("id").getAsString())) return false;
        String type = json.get("type").getAsString(), status = json.get("status").getAsString();
        if (!Set.of("temperature", "humidity", "door").contains(type) ||
            !Set.of("online", "disabled").contains(status)) return false;
        Double value = number(json, "value"), high = number(json, "alarmAbove"), low = number(json, "recoverBelow");
        long timestamp = json.has("ts") ? json.get("ts").getAsLong() : 0;
        long interval = json.get("intervalMs").getAsLong();
        if ((status.equals("online") && value == null) || interval < 100 ||
            ((high == null) != (low == null)) || (high != null && low >= high)) return false;
        String deviceKey = parts[1] + "/" + parts[2];
        Set<String> inventory = sensorInventories.get(deviceKey);
        if (inventory != null && !inventory.contains(parts[4])) return false;
        String key = deviceKey + "/" + parts[4];
        Sensor previousSensor = sensors.get(key);
        if (status.equals("online") && previousSensor != null && timestamp < previousSensor.updated()) return false;
        sensors.put(key, new Sensor(parts[1], parts[2], parts[4], type, status, value, timestamp, high, low, interval, number(json, "baseline")));
        if (status.equals("disabled") || (value != null && low != null && value < low
            && timestamp >= incidentTimes.getOrDefault(key, Long.MIN_VALUE))) {
          activeTemperatureIncidents.remove(key);
          if (timestamp > 0) incidentTimes.merge(key, timestamp, Math::max);
        }
        devices.putIfAbsent(deviceKey, new Device(parts[1], parts[2], "unknown", null, null, null, 0));
        return true;
      }
      if (parts.length != 4)
        return false;
      String key = parts[1] + "/" + parts[2];
      Device previous = devices.getOrDefault(key, new Device(parts[1], parts[2], "unknown", null, null, null, 0));
      if (parts[3].equals("status")) {
        if (!text.equals("online") && !text.equals("offline"))
          return false;
        devices.put(key, new Device(previous.site(), previous.id(), text, previous.temperature(),
            previous.humidity(), previous.door(), previous.updated()));
        return true;
      }
      if (!parts[3].equals("telemetry"))
        return false;
      JsonObject json = JsonParser.parseString(text).getAsJsonObject();
      Double temp = number(json, "temp"), hum = number(json, "hum");
      Integer door = json.has("door") && !json.get("door").isJsonNull() ? json.get("door").getAsInt() : null;
      long timestamp = json.get("ts").getAsLong();
      boolean hasInventory = json.has("sensorIds");
      Set<String> inventory = new HashSet<>();
      if (hasInventory) {
        for (JsonElement entry : json.getAsJsonArray("sensorIds")) {
          String id = entry.getAsString();
          if (id.isEmpty() || id.contains("/") || !inventory.add(id)) return false;
        }
      }
      if ((!hasInventory && temp == null && hum == null && door == null) ||
          (door != null && door != 0 && door != 1) || timestamp < previous.updated())
        return false;
      if (hasInventory) {
        sensorInventories.put(key, Set.copyOf(inventory));
        sensors.entrySet().removeIf(entry -> entry.getKey().startsWith(key + "/")
            && !inventory.contains(entry.getValue().id()));
        activeTemperatureIncidents.removeIf(incident -> incident.startsWith(key + "/")
            && !inventory.contains(incident.substring(key.length() + 1)));
        incidentTimes.keySet().removeIf(incident -> incident.startsWith(key + "/")
            && !inventory.contains(incident.substring(key.length() + 1)));
      }
      devices.put(key, new Device(previous.site(), previous.id(), previous.status(), temp, hum, door, timestamp));
      // The actuator can confirm recovery even if this viewer missed the live RESOLVED message.
      if (temp != null && temp < 6 && json.get("cooling") instanceof JsonPrimitive cooling
          && cooling.isBoolean() && !cooling.getAsBoolean())
        activeTemperatureIncidents.remove(key);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  private static Double number(JsonObject object, String key) {
    JsonElement element = object.get(key);
    if (element == null || element.isJsonNull())
      return null;
    double number = element.getAsDouble();
    if (!Double.isFinite(number))
      throw new IllegalArgumentException("Nonfinite telemetry");
    return number;
  }
}
