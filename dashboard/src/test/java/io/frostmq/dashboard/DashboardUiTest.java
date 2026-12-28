package io.frostmq.dashboard;

import io.frostmq.client.BlockingMqttClient;
import io.frostmq.client.ConnectOptions;
import javafx.application.*;
import javafx.scene.Scene;
import javafx.scene.control.*;
import javafx.scene.image.WritableImage;
import javafx.stage.Window;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.DisabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Opt-in JavaFX tests for the live demo and recovery after a broker restart.
 */
@EnabledIfEnvironmentVariable(named = "FROSTMQ_GUI_TEST", matches = "1")
class DashboardUiTest {
  private static final Path ARTIFACTS = Path.of("../artifacts");
  private static final Pattern BROKER_ADDRESS = Pattern.compile("FrostMQ listening on 127\\.0\\.0\\.1:(\\d+)");
  private static final String SENSOR_TOPIC = "coldchain/warehouse-a/sensor01/";
  private Thread launcher;
  private Process broker;

  private static <T> T fx(Callable<T> action) throws Exception {
    var result = new CompletableFuture<T>();
    Platform.runLater(() -> {
      try {
        result.complete(action.call());
      } catch (Throwable e) {
        result.completeExceptionally(e);
      }
    });
    return result.get(3, TimeUnit.SECONDS);
  }

  private static void await(Callable<Boolean> condition, int seconds) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    while (System.nanoTime() < deadline) {
      try {
        if (condition.call())
          return;
      } catch (IllegalStateException ignored) {
      }
      Thread.sleep(50);
    }
    fail("JavaFX condition timed out");
  }

  private static Scene scene() {
    return Window.getWindows().stream().filter(Window::isShowing).findFirst().orElseThrow().getScene();
  }

  @Test
  @Timeout(25)
  @DisabledIfEnvironmentVariable(named = "FROSTMQ_GUI_RESTART_TEST", matches = "1")
  void liveFleetAlertsNavigationAndRendering() throws Exception {
    launcher = Thread.ofPlatform().name("dashboard-test-launcher").start(() -> Application.launch(DashboardApp.class,
        "--port=" + System.getenv().getOrDefault("FROSTMQ_GUI_PORT", "1883")));
    await(() -> fx(() -> !Window.getWindows().isEmpty()), 8);
    await(() -> fx(() -> ((TableView<?>) scene().lookup("#device-table")).getItems().size() >= 2
        && ((Label) scene().lookup("#connection-status")).getText().startsWith("Live")), 5);
    await(() -> fx(() -> ((TableView<?>) scene().lookup("#sensor-table")).getItems().stream()
        .anyMatch(item -> item instanceof DashboardModel.Sensor sensor && sensor.id().equals("temperature")
            && sensor.device().equals("sensor01"))), 5);
    fx(() -> {
      ((ToggleButton) scene().lookup("#alerts-nav")).fire();
      return null;
    });
    await(() -> fx(() -> ((ListView<?>) scene().lookup("#alert-list")).getItems().stream()
        .anyMatch(item -> ((DashboardModel.Alert) item).severity().equals("CRITICAL"))), 12);
    fx(() -> {
      ((ToggleButton) scene().lookup("#fleet-nav")).fire();
      return null;
    });
    fx(() -> {
      var table = (TableView<?>) scene().lookup("#device-table");
      assertTrue(table.getItems().stream().anyMatch(item -> {
        var device = (DashboardModel.Device) item;
        return device.id().equals("sensor01") && device.status().equals("online") && device.temperature() > 8;
      }));
      snapshot(scene(), ARTIFACTS.resolve("dashboard-fleet.png"));
      return null;
    });
    awaitSensor(device -> {
      if (device.temperature() == null || device.temperature() < 6 || device.temperature() > 8)
        return false;
      assertEquals("Sensor alert active", ((Label) scene().lookup("#fleet-condition-title")).getText());
      return true;
    });
    fx(() -> {
      ((ToggleButton) scene().lookup("#alerts-nav")).fire();
      return null;
    });
    await(() -> fx(() -> ((ListView<?>) scene().lookup("#alert-list")).getItems().stream()
        .anyMatch(item -> ((DashboardModel.Alert) item).severity().equals("RESOLVED"))), 10);
    fx(() -> {
      snapshot(scene(), ARTIFACTS.resolve("dashboard-alerts.png"));
      return null;
    });
  }

  @Test
  @Timeout(45)
  @EnabledIfEnvironmentVariable(named = "FROSTMQ_GUI_RESTART_TEST", matches = "1")
  void dashboardReconnectsAndReceivesFreshTelemetryAfterBrokerRestart() throws Exception {
    int port = startBroker(0, "dashboard-broker-before.log");
    launcher = Thread.ofPlatform().name("dashboard-test-launcher")
        .start(() -> Application.launch(DashboardApp.class, "--port=" + port));
    awaitConnectionStatus("Live MQTT feed");
    try (var sensor = connectSensor(port)) {
      publishAndObserve(sensor, 4.1, ARTIFACTS.resolve("dashboard-before-restart.png"));
    }

    stopBroker();
    awaitConnectionStatus("Connection lost; retrying");
    fx(() -> {
      snapshot(scene(), ARTIFACTS.resolve("dashboard-broker-offline.png"));
      return null;
    });
    System.out.println("RESTART dashboard: Connection lost; retrying");

    assertEquals(port, startBroker(port, "dashboard-broker-after.log"));
    awaitConnectionStatus("Live MQTT feed");
    System.out.println("RESTART dashboard: Live MQTT feed (automatic; no Retry now)");
    try (var sensor = connectSensor(port)) {
      publishAndObserve(sensor, 5.4, null);
      publishAndObserve(sensor, 5.8, ARTIFACTS.resolve("dashboard-after-restart.png"));
    }
  }

  private int startBroker(int port, String logName) throws Exception {
    Files.createDirectories(ARTIFACTS);
    Path log = ARTIFACTS.resolve(logName).toAbsolutePath();
    broker = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar",
        "mqtt-broker/target/mqtt-broker-1.0.0-SNAPSHOT-jar-with-dependencies.jar", Integer.toString(port))
        .directory(Path.of("..").toFile())
        .redirectErrorStream(true)
        .redirectOutput(log.toFile())
        .start();
    await(() -> {
      assertTrue(broker.isAlive(), () -> "Broker exited: " + log);
      return BROKER_ADDRESS.matcher(Files.readString(log)).find();
    }, 8);
    var address = BROKER_ADDRESS.matcher(Files.readString(log));
    assertTrue(address.find());
    System.out.println("RESTART broker PID " + broker.pid() + ": " + address.group());
    return Integer.parseInt(address.group(1));
  }

  private void stopBroker() throws InterruptedException {
    if (broker == null || !broker.isAlive())
      return;
    broker.destroy();
    if (!broker.waitFor(5, TimeUnit.SECONDS)) {
      broker.destroyForcibly();
      assertTrue(broker.waitFor(5, TimeUnit.SECONDS), "Broker process did not stop");
    }
  }

  private static void awaitConnectionStatus(String status) throws Exception {
    await(() -> fx(() -> Window.getWindows().stream().filter(Window::isShowing)
        .map(window -> window.getScene().lookup("#connection-status"))
        .anyMatch(node -> node instanceof Label label && label.getText().equals(status))), 12);
  }

  private static BlockingMqttClient connectSensor(int port) throws Exception {
    var sensor = new BlockingMqttClient();
    try {
      sensor.connect(new ConnectOptions("127.0.0.1", port, "sensor01", "sensor01", "frostmq-demo"));
      sensor.publish(SENSOR_TOPIC + "status", "online".getBytes(StandardCharsets.UTF_8), 1, false);
      awaitSensor(device -> device.status().equals("online"));
      return sensor;
    } catch (Exception failure) {
      sensor.close();
      throw failure;
    }
  }

  private static void publishAndObserve(BlockingMqttClient sensor, double temperature, Path screenshot) throws Exception {
    long timestamp = System.currentTimeMillis();
    String payload = "{\"temp\":" + temperature + ",\"hum\":77,\"door\":0,\"ts\":" + timestamp + "}";
    sensor.publish(SENSOR_TOPIC + "telemetry", payload.getBytes(StandardCharsets.UTF_8), 1, false);
    awaitSensor(device -> device.temperature() != null && device.temperature() == temperature
        && device.updated() == timestamp);
    System.out.println("RESTART dashboard telemetry: sensor01 " + temperature + " °C, ts=" + timestamp);
    if (screenshot != null) {
      fx(() -> {
        snapshot(scene(), screenshot);
        return null;
      });
    }
  }

  private static void awaitSensor(Predicate<DashboardModel.Device> condition) throws Exception {
    await(() -> fx(() -> ((TableView<?>) scene().lookup("#device-table")).getItems().stream()
        .anyMatch(item -> item instanceof DashboardModel.Device device && device.id().equals("sensor01")
            && device.site().equals("warehouse-a") && condition.test(device))), 5);
  }

  private static void snapshot(Scene scene, Path path) throws Exception {
    scene.getRoot().applyCss();
    scene.getRoot().layout();
    WritableImage image = scene.snapshot(null);
    int width = (int) image.getWidth(), height = (int) image.getHeight();
    var rendered = new BufferedImage(width, height, BufferedImage.TYPE_INT_ARGB);
    var reader = image.getPixelReader();
    for (int y = 0; y < height; y++)
      for (int x = 0; x < width; x++)
        rendered.setRGB(x, y, reader.getArgb(x, y));
    Files.createDirectories(path.toAbsolutePath().getParent());
    assertTrue(ImageIO.write(rendered, "png", path.toFile()));
  }

  @AfterEach
  void close() throws Exception {
    try {
      stopBroker();
    } finally {
      try {
        Platform.exit();
      } catch (IllegalStateException ignored) {
      }
      if (launcher != null)
        launcher.join(5000);
    }
  }
}
