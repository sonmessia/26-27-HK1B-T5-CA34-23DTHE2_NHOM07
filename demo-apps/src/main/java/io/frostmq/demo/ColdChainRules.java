package io.frostmq.demo;

import com.google.gson.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Single-worker state machine. Sensor incidents are independent within each device. */
public final class ColdChainRules {
  public record Alert(String rule, String device, Double value, long ts, String site, String sensor) {}
  public record Emission(String topic, String payload, Alert alert) {}
  public record Snapshot(Map<String, Boolean> firing, Set<String> temperatureIncidents) {}

  private final Map<String, Boolean> firing = new HashMap<>();
  private final Set<String> temperatureIncidents = new HashSet<>();
  private final Gson gson = new Gson();

  public Snapshot snapshot() {
    return new Snapshot(Map.copyOf(firing), Set.copyOf(temperatureIncidents));
  }

  static void validateSnapshot(Snapshot snapshot) {
    if (snapshot.firing() == null || snapshot.temperatureIncidents() == null)
      throw new IllegalArgumentException("Invalid incident snapshot");
    for (var entry : snapshot.firing().entrySet()) {
      if (entry.getKey() == null || entry.getValue() == null ||
          (entry.getKey().split("/", -1).length != 2 && entry.getKey().split("/", -1).length != 3) ||
          Arrays.stream(entry.getKey().split("/", -1)).anyMatch(String::isEmpty))
        throw new IllegalArgumentException("Invalid incident key");
    }
    for (String key : snapshot.temperatureIncidents())
      if (key == null || key.split("/", -1).length != 3 || !Boolean.TRUE.equals(snapshot.firing().get(key)))
        throw new IllegalArgumentException("Invalid active temperature incident");
  }

  void restore(Snapshot snapshot) {
    validateSnapshot(snapshot);
    firing.clear();
    firing.putAll(snapshot.firing());
    temperatureIncidents.clear();
    temperatureIncidents.addAll(snapshot.temperatureIncidents());
  }

  public List<Emission> onMessage(String topic, byte[] payload, boolean retained) {
    if (retained) return List.of();
    String[] parts = topic.split("/", -1);
    if (parts.length < 4 || !parts[0].equals("coldchain") || parts[1].isEmpty() || parts[2].isEmpty())
      return List.of();
    String site = parts[1], device = parts[2], deviceKey = site + "/" + device;
    String text = new String(payload, StandardCharsets.UTF_8);
    if (parts.length == 4 && parts[3].equals("status")) {
      if (!text.equals("offline")) return List.of();
      return List.of(alert("WARNING", "device-offline", site, device, null, null));
    }
    Snapshot before = snapshot();
    try {
      JsonObject json = JsonParser.parseString(text).getAsJsonObject();
      if (parts.length == 6 && parts[3].equals("sensors") && parts[5].equals("reading")) {
        String sensor = parts[4];
        if (sensor.isEmpty()) return List.of();
        if (!sensor.equals(json.get("id").getAsString())) return List.of();
        String status = json.get("status").getAsString();
        String type = json.get("type").getAsString();
        boolean actuator = !json.has("actuator") || json.get("actuator").getAsBoolean();
        String key = deviceKey + "/" + sensor;
        if (status.equals("disabled")) {
          boolean wasActive = Boolean.TRUE.equals(firing.remove(key));
          temperatureIncidents.remove(key);
          if (!wasActive) return List.of();
          boolean temperature = type.equals("temperature");
          var events = new ArrayList<Emission>();
          events.add(alert("RESOLVED", temperature ? "temp-high" : "sensor-high", site, device, null, sensor));
          if (temperature && actuator && !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json))
            events.add(command(deviceKey, false));
          return events;
        }
        if (!status.equals("online") || !json.has("alarmAbove") || !json.has("recoverBelow")) return List.of();
        double value = json.get("value").getAsDouble();
        double high = json.get("alarmAbove").getAsDouble(), low = json.get("recoverBelow").getAsDouble();
        if (!Double.isFinite(value) || !Double.isFinite(high) || !Double.isFinite(low) || low >= high) return List.of();
        boolean temperature = type.equals("temperature");
        boolean cooling = json.has("cooling") && json.get("cooling").getAsBoolean();
        boolean active = firing.getOrDefault(key, false);
        String rule = temperature ? "temp-high" : "sensor-high";
        if (!active && value > high) {
          firing.put(key, true);
          if (temperature) temperatureIncidents.add(key);
          var events = new ArrayList<Emission>();
          events.add(alert("CRITICAL", rule, site, device, value, sensor));
          if (temperature && actuator) events.add(command(deviceKey, true));
          return events;
        }
        if (active && value >= low && temperature && actuator && json.has("cooling") && !cooling)
          return List.of(command(deviceKey, true));
        if (active && value < low) {
          firing.put(key, false);
          temperatureIncidents.remove(key);
          var events = new ArrayList<Emission>();
          events.add(alert("RESOLVED", rule, site, device, value, sensor));
          if (temperature && actuator && !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json))
            events.add(command(deviceKey, false));
          return events;
        }
        // After restart the actuator can be restored without inventing a sensor incident.
        if (temperature && actuator && !firing.containsKey(key) && cooling && value < low &&
            !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json)) {
          firing.put(key, false);
          return List.of(command(deviceKey, false));
        }
        if (temperature && actuator && !active && cooling && value < low && !otherTemperatureActive(deviceKey)
            && !peerAboveRecovery(json)) return List.of(command(deviceKey, false));
        return List.of();
      }
      if (parts.length != 4 || !parts[3].equals("telemetry")) return List.of();
      if (json.has("sensorReadings") && json.get("sensorReadings").getAsBoolean()) {
        if (!json.has("sensorIds")) return List.of();
        Set<String> sensorIds = new HashSet<>();
        for (JsonElement element : json.getAsJsonArray("sensorIds")) {
          String id = element.getAsString();
          if (id.isEmpty() || id.contains("/") || !sensorIds.add(id)) return List.of();
        }
        List<Emission> events = new ArrayList<>();
        boolean removedTemperature = false;
        for (String key : new ArrayList<>(firing.keySet())) {
          if (!key.startsWith(deviceKey + "/") || sensorIds.contains(key.substring(deviceKey.length() + 1))) continue;
          boolean wasActive = Boolean.TRUE.equals(firing.remove(key));
          boolean temperature = temperatureIncidents.remove(key);
          if (wasActive) {
            events.add(alert("RESOLVED", temperature ? "temp-high" : "sensor-high", site, device, null,
                key.substring(deviceKey.length() + 1)));
            removedTemperature |= temperature;
          }
        }
        if (removedTemperature && (!json.has("actuator") || json.get("actuator").getAsBoolean())
            && !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json))
          events.add(command(deviceKey, false));
        return events;
      }
      double temp = json.get("temp").getAsDouble();
      if (!Double.isFinite(temp)) return List.of();
      boolean cooling = json.has("cooling") && json.get("cooling").getAsBoolean();
      boolean active = firing.getOrDefault(deviceKey, cooling);
      if (!active && temp > 8) {
        firing.put(deviceKey, true);
        return List.of(alert("CRITICAL", "temp-high", site, device, temp, null), command(deviceKey, true));
      }
      if (active) {
        if (temp < 6) {
          firing.put(deviceKey, false);
          return List.of(alert("RESOLVED", "temp-high", site, device, temp, null), command(deviceKey, false));
        }
        firing.putIfAbsent(deviceKey, true);
      } else if (cooling && temp < 6) return List.of(command(deviceKey, false));
    } catch (RuntimeException ignored) {
      restore(before);
      return List.of();
    }
    return List.of();
  }

  private boolean otherTemperatureActive(String deviceKey) {
    return temperatureIncidents.stream().anyMatch(key -> key.startsWith(deviceKey + "/"));
  }

  private static boolean peerAboveRecovery(JsonObject reading) {
    if (!reading.has("temperaturePeersAboveRecovery")) return false;
    JsonObject peers = reading.getAsJsonObject("temperaturePeersAboveRecovery");
    for (var peer : peers.entrySet()) if (peer.getValue().getAsBoolean()) return true;
    return false;
  }

  private static Emission command(String deviceKey, boolean on) {
    return new Emission("coldchain/" + deviceKey + "/cmd", "{\"power\":\"" + (on ? "on" : "off") + "\"}", null);
  }

  private Emission alert(String severity, String rule, String site, String device, Double value, String sensor) {
    var alert = new Alert(rule, device, value, System.currentTimeMillis(), site, sensor);
    return new Emission("coldchain/alerts/" + severity, gson.toJson(alert), alert);
  }
}
