package io.frostmq.demo;

import io.frostmq.client.*;
import io.frostmq.common.Tls;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public final class RuleEngine implements AutoCloseable {
  private record Event(String topic, byte[] payload, boolean retained) {
  }

  private static final System.Logger LOG = System.getLogger(RuleEngine.class.getName());
  private final MqttClient client;
  private final ReconnectingMqttSession session;
  private final Path alertsPath;
  private final Path statePath;
  private IncidentStore store;
  private final ArrayDeque<ColdChainRules.Emission> pending = new ArrayDeque<>();
  private final BlockingQueue<Event> events = new ArrayBlockingQueue<>(10_000);
  private final ColdChainRules rules = new ColdChainRules();
  private final AtomicBoolean running = new AtomicBoolean();
  private final CompletableFuture<Void> termination = new CompletableFuture<>();
  private volatile Thread worker;
  private boolean started;

  CompletionStage<Void> termination() {
    return termination.minimalCompletionStage();
  }

  public RuleEngine(String host, int port, String password, Path alertsPath) throws IOException {
    this(host, port, password, alertsPath, defaultStatePath(alertsPath));
  }

  public RuleEngine(String host, int port, String password, Path alertsPath, Path statePath) throws IOException {
    this(new BlockingMqttClient(), new ConnectOptions(host, port, "engine-" + UUID.randomUUID(), "engine",
        password.getBytes(StandardCharsets.UTF_8), 30, null, Tls.clientFromEnvironment()), alertsPath, statePath);
  }

  private static Path defaultStatePath(Path alertsPath) {
    return alertsPath.resolveSibling(alertsPath.getFileName() + ".state.json");
  }

  RuleEngine(MqttClient client, ConnectOptions options, Path alertsPath) {
    this(client, options, alertsPath, defaultStatePath(alertsPath));
  }

  RuleEngine(MqttClient client, ConnectOptions options, Path alertsPath, Path statePath) {
    this.client = client;
    this.alertsPath = alertsPath;
    this.statePath = statePath;
    session = new ReconnectingMqttSession(client, options, this::restoreSession, state -> {
      switch (state.status()) {
        case CONNECTED -> LOG.log(System.Logger.Level.INFO, "Rule engine connected and subscribed");
        case RETRYING -> {
          if (running.get())
            LOG.log(System.Logger.Level.WARNING,
                "Rule engine disconnected; reconnecting", state.cause());
        }
        case CONNECTING -> {
        }
      }
    });
  }

  public synchronized void start() throws Exception {
    if (started)
      throw new IllegalStateException("Rule engine cannot be restarted");
    started = true;
    if (alertsPath.toAbsolutePath().normalize().equals(statePath.toAbsolutePath().normalize()))
      throw new IOException("Alert CSV and incident state must use different paths");
    store = new IncidentStore(statePath);
    try {
      var restored = store.load();
      rules.restore(restored.incidents());
      pending.addAll(restored.pending());
    } catch (Exception e) {
      store.close();
      store = null;
      throw e;
    }
    CsvOutput output;
    try {
      output = openCsv();
    } catch (Exception e) {
      store.close();
      store = null;
      throw e;
    }
    BufferedWriter csv = output.writer();
    boolean legacyFormat = output.legacy();
    running.set(true);
    try {
      var connected = session.start().toCompletableFuture();
      worker = Thread.ofVirtual().name("frostmq-rule-worker").start(() -> process(csv, legacyFormat));
      connected.get(12, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      LOG.log(System.Logger.Level.WARNING,
          "Rule engine started without a broker connection; reconnecting in background");
    } catch (Exception e) {
      close();
      if (worker == null) csv.close();
      throw e;
    }
  }

  private record CsvOutput(BufferedWriter writer, boolean legacy) {}

  private CsvOutput openCsv() throws IOException {
    boolean needsHeader = !Files.exists(alertsPath) || Files.size(alertsPath) == 0;
    boolean legacy = false;
    if (!needsHeader) {
      try (var reader = Files.newBufferedReader(alertsPath, StandardCharsets.UTF_8)) {
        String header = reader.readLine();
        if (header == null) throw new IOException("Invalid empty alert CSV");
        legacy = !header.endsWith(",sensor");
      }
    }
    var writer = Files.newBufferedWriter(alertsPath, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
        StandardOpenOption.APPEND);
    try {
      if (needsHeader) {
        writer.write("ts,severity,rule,site,device,value,sensor\n");
        writer.flush();
      }
      return new CsvOutput(writer, legacy);
    } catch (IOException e) {
      writer.close();
      throw e;
    }
  }

  private void restoreSession(MqttClient mqtt) throws MqttException {
    MessageListener listener = (topic, payload, qos, retained) -> {
      if (!retained && !events.offer(new Event(topic, payload, false)))
        LOG.log(System.Logger.Level.ERROR, "Rule engine event queue full; message dropped");
    };
    if (mqtt.subscribe("coldchain/+/+/telemetry", 1, listener) == 128 ||
        mqtt.subscribe("coldchain/+/+/status", 1, listener) == 128 ||
        mqtt.subscribe("coldchain/+/+/sensors/+/reading", 1, listener) == 128)
      throw new MqttException("Rule engine subscriptions denied");
  }

  private void process(BufferedWriter csv, boolean legacyCsv) {
    try (csv) {
      while (running.get()) {
        while (running.get() && !pending.isEmpty()) {
          var emission = pending.peekFirst();
          if (!publishWithRetry(emission.topic(), emission.payload().getBytes(StandardCharsets.UTF_8))) return;
          if (emission.alert() != null) {
            var alert = emission.alert();
            String severity = emission.topic().substring(emission.topic().lastIndexOf('/') + 1);
            csv.write(alert.ts() + "," + severity + "," + CsvFormat.cell(alert.rule()) + ","
                + CsvFormat.cell(alert.site()) + "," + CsvFormat.cell(alert.device() +
                    (legacyCsv && alert.sensor() != null ? "/" + alert.sensor() : "")) + ","
                + (alert.value() == null ? "" : CsvFormat.cell(Double.toString(alert.value())))
                + (legacyCsv ? "" : "," + (alert.sensor() == null ? "" : CsvFormat.cell(alert.sensor()))) + "\n");
            csv.flush();
          }
          pending.removeFirst();
          store.save(rules.snapshot(), pending);
        }
        if (!running.get()) return;
        Event event = events.take();
        var before = rules.snapshot();
        var emissions = rules.onMessage(event.topic(), event.payload(), event.retained());
        var after = rules.snapshot();
        if (!before.equals(after) || !emissions.isEmpty()) {
          pending.addAll(emissions);
          store.save(after, pending);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      if (running.get()) {
        close();
        termination.completeExceptionally(e);
      }
    } catch (Throwable e) {
      if (running.get())
        LOG.log(System.Logger.Level.ERROR, "Rule engine stopped; incident state or archive could not be written or worker failed", e);
      try {
        close();
      } finally {
        termination.completeExceptionally(e);
      }
    } finally {
      termination.complete(null);
    }
  }

  /**
   * Retries transient publish failures while the connection supervisor restores
   * the session.
   */
  private boolean publishWithRetry(String topic, byte[] payload) throws InterruptedException {
    while (running.get()) {
      try {
        client.publish(topic, payload, 1, false);
        return true;
      } catch (MqttException e) {
        if (!running.get())
          return false;
        LOG.log(System.Logger.Level.WARNING, "Rule engine publish failed; will retry", e);
        if (!session.awaitConnected())
          return false;
      }
    }
    return false;
  }

  @Override
  public synchronized void close() {
    running.set(false);
    session.close();
    Thread currentWorker = worker;
    if (currentWorker != null)
      currentWorker.interrupt();
    join(currentWorker);
    if (store != null && (currentWorker == null || currentWorker == Thread.currentThread() || !currentWorker.isAlive())) {
      try {
        store.close();
      } catch (IOException e) {
        LOG.log(System.Logger.Level.ERROR, "Could not close incident state", e);
      }
      store = null;
    }
  }

  private void join(Thread thread) {
    if (thread == null || Thread.currentThread() == thread)
      return;
    try {
      thread.join(2000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  public static void main(String[] args) throws Exception {
    var settings = DemoSettings.parse(args, Set.of("alerts", "state", "duration-seconds"));
    int duration = settings.number("duration-seconds", 0);
    if (duration < 0)
      throw new IllegalArgumentException("Duration must be nonnegative");
    Path alerts = Path.of(settings.text("alerts", "alerts.csv"));
    Path state = Path.of(settings.text("state", defaultStatePath(alerts).toString()));
    try (var engine = new RuleEngine(settings.host(), settings.port(), settings.password(), alerts, state)) {
      Runtime.getRuntime().addShutdownHook(new Thread(engine::close));
      engine.start();
      System.out.println("Rule engine ready. Alerts append to " + settings.text("alerts", "alerts.csv"));
      if (duration == 0)
        engine.termination.get();
      else {
        try {
          engine.termination.get(duration, TimeUnit.SECONDS);
        } catch (TimeoutException ignored) {
          // The requested runtime elapsed without a worker failure.
        }
      }
    }
  }
}
