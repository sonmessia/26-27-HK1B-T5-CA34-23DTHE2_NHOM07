# Independent device and sensor simulation

Build and start the broker and rule engine as described in the main README. Run each device in its own terminal or process, with a unique provisioned account:

```sh
mvn -pl demo-apps exec:java -Dexec.mainClass=io.frostmq.demo.DeviceSimulator \
  -Dexec.args="--device sensor01 --sensors examples/device-sensors.json"
mvn -pl demo-apps exec:java -Dexec.mainClass=io.frostmq.demo.DeviceSimulator \
  -Dexec.args="--device sensor02 --sensors examples/device-sensors.json"
```

Paths are relative to the working directory from which Maven is invoked. Stop either process independently. `--device` and `--nodes` are mutually exclusive; the existing multi-device demo remains available. Each device ID must match a broker account; the included accounts are `sensor01` through `sensor10`. Supply the password via `FROSTMQ_PASSWORD` if needed. Only `sensor01` and `sensor02` have cooling actuators in this demo.

The JSON array supplies sensor configurations for that device; different processes may use different files. Each sensor has a unique ID within its device, a type (`temperature`, `humidity`, or `door`), `enabled`, `intervalMs` (at least 100 ms), and a numeric `baseline`. Changes take effect on restart. If omitted, `enabled` defaults to true, `intervalMs` to 2000 and `baseline` to 0. Without `--sensors`, the default configuration contains one enabled sensor of each type.

Each sensor independently samples and publishes a retained JSON reading at `coldchain/{site}/{device}/sensors/{sensor}/reading`, with its ID, type, status (`online` or `disabled`), interval and baseline; enabled readings also contain a value and timestamp. Sensor readings are retained snapshots: determine whether a device is currently reachable from its separate `status` topic, since an old sensor snapshot can remain after disconnection. The broker's Last Will marks the device offline on an unexpected disconnect.

The dashboard lists each sensor, its last value, status, threshold, and timestamp. The rule engine monitors each sensor independently: `alarmAbove` triggers a CRITICAL alert when exceeded, and `recoverBelow` resolves it once the reading drops below that value. Temperature sensors default to 8 and 6; other sensor types have no alarm unless both thresholds are configured. For example, a humidity sensor can use `"alarmAbove":85, "recoverBelow":80`. The recovery threshold must be less than the alarm threshold. Alerts include the sensor ID; newly created CSV archives have a `sensor` column. When appending to an older CSV, the sensor ID is appended to the device field as `device/sensor` to preserve the existing header.

Temperature incidents control a shared device actuator: cooling stays on while another temperature incident remains active or a reported temperature sensor is above its recovery threshold. The dashboard also keeps the device-level telemetry roster for compatibility. Device-level telemetry contains the first enabled sensor of each type; new sensor-aware devices identify it so the engine does not issue duplicate alerts. Older MQTT clients publishing only device telemetry continue to use the 8/6 °C rule. Fault injection targets the first enabled temperature sensor, and the built-in cooling model acts on temperature sensors in that device. Retained sensor readings are snapshots; the dashboard displays their effective status as offline whenever the parent device is offline or unknown.

The engine keeps active sensor incidents in memory. After an engine restart it can restore the shared actuator using the reported sensor readings and cooling state, but it does not infer which sensor caused an earlier incident or invent a `RESOLVED` alert. The dashboard clears a missed sensor resolution when a newer reading confirms recovery. Each device advertises its current sensor inventory so removed sensors and their incidents can be cleared even if the broker still retains an old reading.

Sensor sample timestamps and rule-engine alert timestamps must use synchronized clocks: the dashboard uses them to avoid clearing a newer incident with an older reading.
