package io.frostmq.demo;

import com.google.gson.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Single-worker state machine. Sensor incidents are independent within each device. */
public final class ColdChainRules {
  public record Alert(String rule, String device, Double value, long ts, String site, String sensor) {}
  public record Emission(String topic, String payload, Alert alert) {}

  private final Map<String, Boolean> firing = new HashMap<>();
  private final Set<String> temperatureIncidents = new HashSet<>();
  private final Gson gson = new Gson();

  public List<Emission> onMessage(String topic, byte[] payload, boolean retained) {
    if (retained) return List.of();
    String[] parts = topic.split("/", -1);
    if (parts.length < 4 || !parts[0].equals("coldchain")) return List.of();
    String site = parts[1], device = parts[2], deviceKey = site + "/" + device;
    String text = new String(payload, StandardCharsets.UTF_8);
    if (parts.length == 4 && parts[3].equals("status")) {
      if (!text.equals("offline")) return List.of();
      return List.of(alert("WARNING", "device-offline", site, device, null, null));
    }
    try {
      JsonObject json = JsonParser.parseString(text).getAsJsonObject();
      if (parts.length == 6 && parts[3].equals("sensors") && parts[5].equals("reading")) {
        String sensor = parts[4];
        if (!sensor.equals(json.get("id").getAsString())) return List.of();
        String status = json.get("status").getAsString();
        String type = json.get("type").getAsString();
        String key = deviceKey + "/" + sensor;
        if (status.equals("disabled")) {
          boolean wasActive = Boolean.TRUE.equals(firing.remove(key));
          temperatureIncidents.remove(key);
          if (!wasActive) return List.of();
          boolean temperature = type.equals("temperature");
          var events = new ArrayList<Emission>();
          events.add(alert("RESOLVED", temperature ? "temp-high" : "sensor-high", site, device, null, sensor));
          if (temperature && !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json))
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
          if (temperature) events.add(command(deviceKey, true));
          return events;
        }
        if (active && value < low) {
          firing.put(key, false);
          temperatureIncidents.remove(key);
          var events = new ArrayList<Emission>();
          events.add(alert("RESOLVED", rule, site, device, value, sensor));
          if (temperature && !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json))
            events.add(command(deviceKey, false));
          return events;
        }
        // After an engine restart, the actuator state can recover a missed incident.
        if (temperature && !firing.containsKey(key) && cooling && value < low &&
            !otherTemperatureActive(deviceKey) && !peerAboveRecovery(json)) {
          firing.put(key, false);
          return List.of(alert("RESOLVED", rule, site, device, value, sensor), command(deviceKey, false));
        }
        if (temperature && !active && cooling && value < low && !otherTemperatureActive(deviceKey)
            && !peerAboveRecovery(json)) return List.of(command(deviceKey, false));
        return List.of();
      }
      if (parts.length != 4 || !parts[3].equals("telemetry") ||
          (json.has("sensorReadings") && json.get("sensorReadings").getAsBoolean())) return List.of();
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
