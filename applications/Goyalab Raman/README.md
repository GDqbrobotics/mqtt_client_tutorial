# GoyaLab Raman Spectrometer — MQTT Application

MQTT state-machine application for a GoyaLab Raman Spectrometer. The
simulated backend is available now; instrument communication is intentionally
left as a scaffold in [`goyalab_api.py`](./goyalab_api.py) until the API details
are available.

## Run in simulation mode

Start an MQTT broker, then run:

```bash
mosquitto -d -p 1883
python "applications/Goyalab Raman/goyalab_mqtt_app.py"
```

By default, the app publishes status to
`automata/subsystem/raman/status` and listens for commands on
`automata/subsystem/raman/event`. Trigger a simulated acquisition with:

```bash
mosquitto_pub \
  -t "automata/subsystem/raman/event" \
  -m '{"event":"measure","object_id":"sample_01"}'
```

The state sequence is `initializing` → `ready` → `measuring` →
`measure_complete` → `ready`. Each result is written to
`measures/<object_id>_0.json`, then `_1.json`, and so on for repeated
measurements of the same object. Each file contains a synthetic spectrum with
`wavenumber_cm1` and `intensity` values.

Override the simulation time or MQTT settings with command-line options:

```bash
python "applications/Goyalab Raman/goyalab_mqtt_app.py" \
  --broker localhost --port 1883 --measure-duration 1.5
```

## API integration boundary

The app's `GoyaLabMeasurer` delegates `connect`, `measure`, and `close` to
`GoyaLabAPI`. These methods currently raise `NotImplementedError`; therefore
`--device api` is a placeholder and cannot perform measurements yet. Add
instrument-specific communication only in `goyalab_api.py` when the API
documentation and connection details are available.

```bash
python "applications/Goyalab Raman/goyalab_mqtt_app.py" --device api
```

The API mode reports the unimplemented connection via the application log.
