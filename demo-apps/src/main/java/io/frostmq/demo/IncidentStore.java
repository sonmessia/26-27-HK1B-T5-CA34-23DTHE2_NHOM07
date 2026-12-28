package io.frostmq.demo;

import com.google.gson.*;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Single-writer, atomic snapshot and durable outbox for the rule engine. */
final class IncidentStore implements AutoCloseable {
  record State(int version, ColdChainRules.Snapshot incidents, List<ColdChainRules.Emission> pending) {}
  private final Gson gson = new Gson();
  private final Path path;
  private final FileChannel lockChannel;
  private final FileLock lock;

  IncidentStore(Path statePath) throws IOException {
    path = statePath.toAbsolutePath();
    Path parent = path.getParent();
    if (!Files.isDirectory(parent)) throw new IOException("State directory does not exist: " + parent);
    lockChannel = FileChannel.open(parent.resolve(path.getFileName() + ".lock"),
        StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    FileLock acquired;
    try {
      acquired = lockChannel.tryLock();
    } catch (OverlappingFileLockException e) {
      acquired = null;
    } catch (IOException e) {
      lockChannel.close();
      throw e;
    }
    if (acquired == null) {
      lockChannel.close();
      throw new IOException("Incident state is already in use: " + path);
    }
    lock = acquired;
  }

  State load() throws IOException {
    if (Files.notExists(path)) return new State(1, new ColdChainRules.Snapshot(Map.of(), Set.of()), List.of());
    try {
      State state = gson.fromJson(Files.readString(path), State.class);
      if (state == null || state.version() != 1 || state.incidents() == null || state.pending() == null)
        throw new IllegalArgumentException("Invalid state envelope");
      ColdChainRules.validateSnapshot(state.incidents());
      for (var emission : state.pending()) {
        if (emission == null || emission.topic() == null || emission.payload() == null)
          throw new IllegalArgumentException("Invalid pending emission");
        if (emission.alert() != null && (emission.alert().rule() == null || emission.alert().site() == null
            || emission.alert().device() == null)) throw new IllegalArgumentException("Invalid pending alert");
      }
      return new State(1, state.incidents(), List.copyOf(state.pending()));
    } catch (RuntimeException e) {
      throw new IOException("Invalid incident state: " + path, e);
    }
  }

  void save(ColdChainRules.Snapshot snapshot, Collection<ColdChainRules.Emission> pending) throws IOException {
    byte[] bytes = gson.toJson(new State(1, snapshot, List.copyOf(pending))).getBytes(StandardCharsets.UTF_8);
    Path temp = Files.createTempFile(path.getParent(), ".frostmq-state-", ".tmp");
    try {
      try (var channel = FileChannel.open(temp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
        ByteBuffer data = ByteBuffer.wrap(bytes);
        while (data.hasRemaining()) channel.write(data);
        channel.force(true);
      }
      Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  @Override public void close() throws IOException {
    try { lock.release(); } finally { lockChannel.close(); }
  }
}
