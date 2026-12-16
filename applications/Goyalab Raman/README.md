# GoyaLab Raman Spectrometer — MQTT Application

MQTT state-machine application for a GoyaLab Raman Spectrometer. It supports a
simulated backend and a hardware backend using the bundled Linux library in
[`lib_raman_ubuntu`](./lib_raman_ubuntu).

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

## Hardware mode

Install the bundled library's Python dependency, connect the spectrometer,
then select the API backend:

```bash
python -m pip install -r "applications/Goyalab Raman/lib_raman_ubuntu/requirements.txt"
python "applications/Goyalab Raman/goyalab_mqtt_app.py" --device api
```

The adapter connects using automatic device detection, sets a 1000 ms
exposure and gain 15, and captures a dark frame followed by a laser-on frame
at 20% power. It switches the laser off after acquisition. Results contain
the raw and dark counts plus a dark-corrected spectrum indexed by detector
pixel; the supplied library does not provide wavelength calibration.

`GoyaLabAPI` can also be constructed programmatically with explicit
`controller_port` and `laser_port` values, or with different exposure, gain,
and laser-power settings. Both ports must be supplied together.
