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

The existing dashboard and rule engine still receive the device-level telemetry message every two seconds. It contains the latest value of the first enabled sensor of each type; additional sensors are available through their own reading topics and do not independently trigger the existing temperature rule. Fault injection targets the first enabled temperature sensor, and the built-in cooling model acts on temperature sensors in that device.
