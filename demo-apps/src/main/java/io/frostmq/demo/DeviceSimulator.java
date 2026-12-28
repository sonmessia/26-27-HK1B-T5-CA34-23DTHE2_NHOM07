package io.frostmq.demo;

import com.google.gson.*;
import io.frostmq.client.*;
import io.frostmq.common.*;
import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public final class DeviceSimulator implements AutoCloseable {
  private static final Gson GSON = new Gson();
  private static final System.Logger LOG = System.getLogger(DeviceSimulator.class.getName());

  private static final class Node {
    final String id;
    final boolean actuator;
    final BlockingMqttClient client = new BlockingMqttClient();
    final AtomicBoolean cooling = new AtomicBoolean();
    final CompletableFuture<Void> ready = new CompletableFuture<>();
    volatile ReconnectingMqttSession session;
    final List<Sensor> sensors;

    Node(String id, boolean actuator, List<SensorConfig> configs) {
      this.id = id;
      this.actuator = actuator;
      this.sensors = configs.stream().map(Sensor::new).toList();
    }
  }

  private static final class Sensor {
    final SensorConfig config;
    final AtomicBoolean fault = new AtomicBoolean();
    volatile double value;
    volatile long sampledAt;
    Sensor(SensorConfig config) {
      this.config = config;
      this.value = config.baseline();
    }
  }

  private final DemoSettings settings;
  private final SSLContext tls;
  private final Map<String, Node> nodes = new LinkedHashMap<>();
  private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
  private final AtomicBoolean running = new AtomicBoolean();
  private boolean started;

  public DeviceSimulator(String host, int port, String site, int count, String password) throws IOException {
    this(host, port, site, makeIds(count), password, SensorConfig.defaults());
  }

  public DeviceSimulator(String host, int port, String site, List<String> ids, String password,
      List<SensorConfig> sensors) throws IOException {
    if (ids.isEmpty() || sensors.isEmpty())
      throw new IllegalArgumentException("Devices and sensors must not be empty");
    if (sensors.stream().map(SensorConfig::id).distinct().count() != sensors.size())
      throw new IllegalArgumentException("Duplicate sensor ID");
    if (ids.stream().distinct().count() != ids.size())
      throw new IllegalArgumentException("Duplicate device ID");
    for (String id : ids)
      if (!TopicMatcher.validTopic(id) || id.contains("/"))
        throw new IllegalArgumentException("Invalid device ID");
    if (!TopicMatcher.validTopic(site) || site.contains("/"))
      throw new IllegalArgumentException("Invalid site");
    settings = new DemoSettings(host, port, site, password, Map.of());
    tls = Tls.clientFromEnvironment();
    for (String id : ids)
      nodes.put(id, new Node(id, id.equals("sensor01") || id.equals("sensor02"), sensors));
  }

  private static List<String> makeIds(int count) {
    if (count < 1)
      throw new IllegalArgumentException("Node count must be positive");
    List<String> ids = new ArrayList<>();
    for (int i = 1; i <= count; i++)
      ids.add(String.format(Locale.ROOT, "sensor%02d", i));
    return ids;
  }

  public synchronized void start() throws Exception {
    if (started)
      throw new IllegalStateException("Simulator cannot be restarted");
    started = true;
    running.set(true);
    nodes.values().forEach(node -> workers.submit(() -> runNode(node)));
    try {
      CompletableFuture.allOf(nodes.values().stream().map(node -> node.ready).toArray(CompletableFuture[]::new))
          .get(12, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      LOG.log(System.Logger.Level.WARNING,
          "Simulator started before every node connected; reconnecting in background");
    } catch (Exception e) {
      close();
      throw e;
    }
  }

  public void injectFault(String device) {
    Node node = nodes.get(device);
    if (node == null)
      throw new IllegalArgumentException("Unknown simulated device");
    Sensor sensor = node.sensors.stream().filter(s -> s.config.enabled() && s.config.type().equals("temperature"))
        .findFirst().orElseThrow(() -> new IllegalStateException("Device has no enabled temperature sensor"));
    sensor.fault.set(true);
  }

  public boolean cooling(String device) {
    return nodes.get(device).cooling.get();
  }

  private void runNode(Node node) {
    String base = "coldchain/" + settings.site() + "/" + node.id;
    var will = new PublishPacket(base + "/status", bytes("offline"), 1, true, false, 0);
    var options = new ConnectOptions(settings.host(), settings.port(), node.id, node.id,
        bytes(settings.password()), 30, will, tls);
    node.session = new ReconnectingMqttSession(node.client, options,
        mqtt -> restoreNode(node, base, mqtt), state -> {
          switch (state.status()) {
            case CONNECTED -> LOG.log(System.Logger.Level.INFO,
                "Simulated node " + node.id + " connected");
            case RETRYING -> {
              if (running.get())
                LOG.log(System.Logger.Level.WARNING,
                    "Simulated node " + node.id + " disconnected; reconnecting", state.cause());
            }
            case CONNECTING -> {
            }
          }
        });
    node.session.start().whenComplete((ignored, error) -> {
      if (error == null)
        node.ready.complete(null);
      else
        node.ready.completeExceptionally(error);
    });
    try {
      if (!node.session.awaitConnected())
        return;
      for (Sensor sensor : node.sensors)
        workers.submit(() -> runSensor(node, sensor, base));
      while (running.get() && !Thread.currentThread().isInterrupted()) {
        try {
          publishTelemetry(node, base);
          Thread.sleep(2000);
        } catch (MqttException e) {
          if (!node.session.awaitConnected())
            return;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      if (!node.ready.isDone())
        node.ready.completeExceptionally(new CancellationException("Simulator stopped before node connected"));
      node.session.close();
    }
  }

  private void restoreNode(Node node, String base, MqttClient mqtt) throws MqttException {
    if (node.actuator) {
      int grant = mqtt.subscribe("coldchain/+/" + node.id + "/cmd", 1,
          (topic, payload, qos, retained) -> applyCommand(node, payload));
      if (grant == 128)
        throw new MqttException("Actuator subscription denied");
    }
    mqtt.publish(base + "/status", bytes("online"), 1, true);
  }

  private static void applyCommand(Node node, byte[] payload) {
    try {
      String power = JsonParser.parseString(new String(payload, StandardCharsets.UTF_8))
          .getAsJsonObject().get("power").getAsString();
      if (power.equals("on") || power.equals("off"))
        node.cooling.set(power.equals("on"));
    } catch (RuntimeException e) {
      LOG.log(System.Logger.Level.WARNING, "Invalid actuator command ignored");
    }
  }

  private void runSensor(Node node, Sensor sensor, String base) {
    while (running.get() && !Thread.currentThread().isInterrupted()) {
      try {
        if (!node.session.awaitConnected())
          return;
        SensorConfig config = sensor.config;
        if (config.enabled()) {
          var random = ThreadLocalRandom.current();
          switch (config.type()) {
            case "temperature" -> {
              if (sensor.fault.compareAndSet(true, false))
                sensor.value = 9.5;
              else if (node.cooling.get())
                sensor.value = Math.max(config.baseline(), sensor.value - 1.2);
              else
                sensor.value += (config.baseline() - sensor.value) * 0.08 + random.nextDouble(-0.25, 0.25);
            }
            case "humidity" -> sensor.value = config.baseline() + random.nextDouble(-6, 6);
            case "door" -> sensor.value = random.nextInt(20) == 0 ? 1 : 0;
          }
          sensor.value = Math.round(sensor.value * 100.0) / 100.0;
          sensor.sampledAt = System.currentTimeMillis();
        }
        var reading = new JsonObject();
        reading.addProperty("id", config.id());
        reading.addProperty("type", config.type());
        reading.addProperty("status", config.enabled() ? "online" : "disabled");
        reading.addProperty("intervalMs", config.intervalMs());
        reading.addProperty("baseline", config.baseline());
        if (config.alarmAbove() != null) {
          reading.addProperty("alarmAbove", config.alarmAbove());
          reading.addProperty("recoverBelow", config.recoverBelow());
        }
        reading.addProperty("cooling", node.cooling.get());
        reading.addProperty("actuator", node.actuator);
        var peers = new JsonObject();
        for (Sensor other : node.sensors) {
          if (other.config.enabled() && other.config.type().equals("temperature") && other.config.recoverBelow() != null)
            peers.addProperty(other.config.id(), other.value >= other.config.recoverBelow());
        }
        reading.add("temperaturePeersAboveRecovery", peers);
        if (config.enabled()) {
          reading.addProperty("value", sensor.value);
          reading.addProperty("ts", sensor.sampledAt);
        }
        node.client.publish(base + "/sensors/" + config.id() + "/reading", bytes(GSON.toJson(reading)), 1, true);
        Thread.sleep(config.intervalMs());
      } catch (MqttException e) {
        // The next iteration waits for the device session to reconnect.
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private static void publishTelemetry(Node node, String base) throws MqttException {
    var telemetry = new JsonObject();
    // The legacy view uses the first enabled sensor of each type.
    for (Sensor sensor : node.sensors) {
      if (!sensor.config.enabled()) continue;
      String field = switch (sensor.config.type()) {
        case "temperature" -> "temp";
        case "humidity" -> "hum";
        default -> "door";
      };
      if (!telemetry.has(field)) telemetry.addProperty(field, sensor.value);
    }
    telemetry.addProperty("ts", System.currentTimeMillis());
    telemetry.addProperty("cooling", node.cooling.get());
    telemetry.addProperty("actuator", node.actuator);
    telemetry.addProperty("sensorReadings", true);
    var sensorIds = new JsonArray();
    var peers = new JsonObject();
    for (Sensor sensor : node.sensors) {
      sensorIds.add(sensor.config.id());
      if (sensor.config.enabled() && sensor.config.type().equals("temperature") && sensor.config.recoverBelow() != null)
        peers.addProperty(sensor.config.id(), sensor.value >= sensor.config.recoverBelow());
    }
    telemetry.add("sensorIds", sensorIds);
    telemetry.add("temperaturePeersAboveRecovery", peers);
    node.client.publish(base + "/telemetry", bytes(GSON.toJson(telemetry)), 1, true);
  }

  @Override
  public synchronized void close() {
    running.set(false);
    nodes.values().forEach(node -> {
      try {
        node.client.publish("coldchain/" + settings.site() + "/" + node.id + "/status",
            bytes("offline"), 0, true);
      } catch (MqttException ignored) {
      }
    });
    nodes.values().forEach(node -> {
      if (node.session != null)
        node.session.close();
    });
    workers.shutdownNow();
    try {
      workers.awaitTermination(4, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }

  public static void main(String[] args) throws Exception {
    var settings = DemoSettings.parse(args, Set.of("nodes", "device", "sensors", "fault", "fault-after-seconds", "duration-seconds"));
    int duration = settings.number("duration-seconds", 0);
    int faultAfter = settings.number("fault-after-seconds", 6);
    if (duration < 0 || faultAfter < 0)
      throw new IllegalArgumentException("Durations must be nonnegative");
    if (settings.flags().containsKey("device") && settings.flags().containsKey("nodes"))
      throw new IllegalArgumentException("Use either --device or --nodes");
    var ids = settings.flags().containsKey("device") ? List.of(settings.text("device", ""))
        : makeIds(settings.number("nodes", 5));
    var sensors = settings.flags().containsKey("sensors")
        ? SensorConfig.load(Path.of(settings.text("sensors", ""))) : SensorConfig.defaults();
    try (var simulator = new DeviceSimulator(settings.host(), settings.port(), settings.site(),
        ids, settings.password(), sensors)) {
      Runtime.getRuntime().addShutdownHook(new Thread(simulator::close));
      simulator.start();
      System.out.println("Sensor simulator started. sensor01 and sensor02 include cooling actuators.");
      String fault = settings.text("fault", "");
      boolean injected = fault.isEmpty();
      long start = System.nanoTime();
      while (duration == 0 || System.nanoTime() - start < TimeUnit.SECONDS.toNanos(duration)) {
        if (!injected && System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(faultAfter)) {
          simulator.injectFault(fault);
          injected = true;
          System.out.println("Temperature fault injected.");
        }
        Thread.sleep(250);
      }
    }
  }
}
