package io.frostmq.demo;

import com.google.gson.*;
import io.frostmq.common.TopicMatcher;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Per-sensor configuration. IDs are unique within a device. */
public record SensorConfig(String id, String type, boolean enabled, long intervalMs, double baseline,
    Double alarmAbove, Double recoverBelow) {
  public SensorConfig(String id, String type, boolean enabled, long intervalMs, double baseline) {
    this(id, type, enabled, intervalMs, baseline, type.equals("temperature") ? 8.0 : null,
        type.equals("temperature") ? 6.0 : null);
  }
  public SensorConfig {
    if (id == null || !TopicMatcher.validTopic(id) || id.contains("/"))
      throw new IllegalArgumentException("Invalid sensor ID");
    if (!Set.of("temperature", "humidity", "door").contains(type))
      throw new IllegalArgumentException("Unsupported sensor type: " + type);
    if ((alarmAbove == null) != (recoverBelow == null) ||
        (alarmAbove != null && (!Double.isFinite(alarmAbove) || !Double.isFinite(recoverBelow) || recoverBelow >= alarmAbove)))
      throw new IllegalArgumentException("Invalid alarm thresholds");
    if (intervalMs < 100 || !Double.isFinite(baseline))
      throw new IllegalArgumentException("Invalid sensor interval or baseline");
  }

  public static List<SensorConfig> defaults() {
    return List.of(new SensorConfig("temperature", "temperature", true, 2000, 4),
        new SensorConfig("humidity", "humidity", true, 2000, 78),
        new SensorConfig("door", "door", true, 2000, 0));
  }

  public static List<SensorConfig> load(Path path) throws IOException {
    JsonArray array = JsonParser.parseString(Files.readString(path)).getAsJsonArray();
    List<SensorConfig> result = new ArrayList<>();
    Set<String> ids = new HashSet<>();
    for (JsonElement element : array) {
      JsonObject sensor = element.getAsJsonObject();
      SensorConfig config = new SensorConfig(sensor.get("id").getAsString(), sensor.get("type").getAsString(),
          !sensor.has("enabled") || sensor.get("enabled").getAsBoolean(),
          sensor.has("intervalMs") ? sensor.get("intervalMs").getAsLong() : 2000,
          sensor.has("baseline") ? sensor.get("baseline").getAsDouble() : 0,
          sensor.has("alarmAbove") ? Double.valueOf(sensor.get("alarmAbove").getAsDouble())
              : sensor.get("type").getAsString().equals("temperature") ? Double.valueOf(8.0) : null,
          sensor.has("recoverBelow") ? Double.valueOf(sensor.get("recoverBelow").getAsDouble())
              : sensor.get("type").getAsString().equals("temperature") ? Double.valueOf(6.0) : null);
      if (!ids.add(config.id()))
        throw new IllegalArgumentException("Duplicate sensor ID: " + config.id());
      result.add(config);
    }
    if (result.isEmpty())
      throw new IllegalArgumentException("At least one sensor is required");
    return List.copyOf(result);
  }
}
