#!/usr/bin/env python3
"""
VimbaX Camera MQTT Application
==========================

Example application for the VimbaX Camera instrument that integrates the
``mqtt_client`` library (see ``mqtt_client.py`` in the project root) to
expose the instrument state over MQTT.

State machine
-------------
    +----------------+   connect   +----------------+
    |                |------------>|                |
    |  INITIALIZING  |             |     READY      |
    |                |<------------+                |
    +----------------+   <--- save +----------------+
                          |   measurement           |
                          |   file                  |
                          |                         v
                +----------------+           +----------------+
                |                |           |                |
                |  MEASURING     |  measure  |  MEASURE_COMPLETE|
                |                |<----------|                |
                +----------------+  complete +----------------+

    * ``initializing``      - starting up, connecting to the instrument
    * ``ready``            - idle, waiting for a "measure" command
    * ``measuring``        - a camera acquisition is in progress
    * ``measure_complete`` - acquisition finished, result being saved
    * ``error``            - camera initialization failed

Behaviour
---------
* The current state is published to the *status topic* every 2 seconds and
  at once on every change, as JSON:
  ``{"state": ..., "object": ..., "waypoint": ..., "timestamp": ...}``.
* When a command of the form ``measure <object_name>`` (optionally quoted,
  e.g. ``measure 'sample_01'``) arrives on the *command topic*, the app
  transitions from ``ready`` to ``measuring`` and triggers an acquisition.
* When the acquisition is taken, the app moves to ``measure_complete`` and
  saves a JPEG frame and JSON metadata under a directory named after the
  object, then returns to ``ready``. Commands may also include the camera
  pose and the waypoint number, repeated in the status:
  ``acquire: object_3; camera pose: [x, y, z, qx, qy, qz, qw]; waypoint_5``.

Usage
-----
    # 1. start a local broker (or point at your own broker)
    mosquitto -d -p 1883

    # 2. run the application (simulation by default)
    python vimbax_mqtt_app.py

        # against a real VimbaX instrument
    python vimbax_mqtt_app.py --device real

VmbPy must be installed with the Vimba X SDK for real-camera mode.

    # point at an existing broker / custom topics
    python vimbax_mqtt_app.py --broker 192.168.1.50 --port 1883 \
        --status-topic vimbax/status --command-topic vimbax/commands

Sending a test command (from another terminal):
    mosquitto_pub -t "vimbax/commands" -m "acquire: object_1; camera pose: [0.4, 0.1, 0.6, 0, 0, 0, 1]; waypoint_1"
"""

import os
import sys
import json
import time
import signal
import shlex
import math
import copy
import re
import argparse
import logging
import threading
import subprocess
from contextlib import ExitStack
from abc import ABC, abstractmethod
from datetime import datetime
from enum import Enum

# ---------------------------------------------------------------------------
# Make the project root importable so we can reuse the shared MQTT library.
# ---------------------------------------------------------------------------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, "..", ".."))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from mqtt_client import MQTTClient, MQTTConfig, TopicConfig  # noqa: E402


# ---------------------------------------------------------------------------
# States
# ---------------------------------------------------------------------------
class State(Enum):
    """States of the VimbaX Camera application."""

    INITIALIZING = "initializing"
    READY = "ready"
    MEASURING = "measuring"
    MEASURE_COMPLETE = "measure_complete"
    PROCESSING = "processing"
    ERROR = "error"


# ---------------------------------------------------------------------------
# Measurer abstraction
# ---------------------------------------------------------------------------
class Measurer(ABC):
    """Abstract backend that performs a camera acquisition."""

    @abstractmethod
    def start(self):
        """Prepare the backend (connect / login)."""

    @abstractmethod
    def measure(self, object_name: str, exposure_us=None):
        """Block until the measurement for ``object_name`` is taken.

        Returns a JSON-serialisable dict describing the measurement.
        """

    @abstractmethod
    def stop(self):
        """Release the backend."""


class SimulatedMeasurer(Measurer):
    """
    A measurer that fakes an acquisition.

    Used as the default so the application runs without any VimbaX hardware.
    It mimics a few seconds of acquisition time and returns a small,
    deterministic-looking result payload.
    """

    def __init__(self, duration: float = 3.0):
        if not math.isfinite(duration) or duration < 0:
            raise ValueError("Simulation duration must be a finite non-negative value")
        self._duration = duration
        self._running = False

    def start(self):
        self._running = True

    def measure(self, object_name: str, exposure_us=None):
        # Simulate the Camera exposure time.
        time.sleep(self._duration)
        import numpy as np

        return {
            "image": np.full((64, 64, 3), 127, dtype=np.uint8),
            "object": object_name,
            "simulated": True,
            "timestamp": datetime.now().isoformat(),
            "duration_s": self._duration,
        }

    def stop(self):
        self._running = False


class VimbaXSystem(Measurer):
    """
    VimbaX camera backend
    """

    def __init__(self, camera_id: str = None, timeout: float = 3.0):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("Camera timeout must be a finite positive value")
        self._camera_id = camera_id
        self._timeout = timeout
        self._stack = None
        self._camera = None
        self._camera_lock = threading.RLock()
        self._frame_lock = threading.Lock()
        self._pending_capture = None
        self._stream_error = None
        self._capture_failed = False

    def start(self):
        with self._camera_lock:
            if self._camera is None:
                self._start_camera()

    def _start_camera(self):
        import importlib

        vmbpy = importlib.import_module("vmbpy")

        stack = ExitStack()
        try:
            system = vmbpy.VmbSystem.get_instance()
            system.set_path_configuration(
                "/opt/SVS/SVCamKit/SDK/Linux64_x64/cti/libsv_u3v_tl_x64.cti"
            )
            vmb = stack.enter_context(system)
            if self._camera_id:
                camera = vmb.get_camera_by_id(self._camera_id)
            else:
                cameras = vmb.get_all_cameras()
                if not cameras:
                    raise RuntimeError("No VimbaX cameras are accessible")
                camera = cameras[0]

            stack.enter_context(camera)
            self._camera = camera
            self._stack = stack

            camera.set_pixel_format(vmbpy.PixelFormat.BayerBG12Packed)

            camera.AcquisitionMode.set("Continuous")

            camera.TriggerSelector.set("AcquisitionStart")
            camera.TriggerMode.set("Off")
            camera.TriggerSelector.set("FrameStart")
            camera.TriggerMode.set("Off")
            camera.TriggerSource.set("Software")
            camera.TriggerMode.set("On")

            streams = camera.get_streams()
            if streams:
                try:
                    packet_size = streams[0].GVSPAdjustPacketSize
                    packet_size.run()
                    while not packet_size.is_done():
                        time.sleep(0.01)
                except (AttributeError, vmbpy.VmbFeatureError):
                    logging.debug("Packet-size adjustment is unavailable")

            self._stream_error = None
            self._capture_failed = False

            camera.start_streaming(handler=self._on_frame, buffer_count=5)
            stack.callback(camera.stop_streaming)
        except BaseException:
            stack.close()
            self._camera = None
            self._stack = None
            raise

    def _on_frame(self, camera, stream, frame):
        request = None

        try:
            with self._frame_lock:
                request = self._pending_capture
                self._pending_capture = None

            if request is not None:
                request["frame"] = copy.deepcopy(frame)

        except Exception as exc:
            if request is not None:
                request["error"] = exc
            logging.exception("Copy received image error")

        finally:
            try:
                camera.queue_frame(frame)
            except Exception as exc:
                with self._frame_lock:
                    self._stream_error = exc

                    if self._pending_capture is not None:
                        pending = self._pending_capture
                        pending["error"] = exc
                        pending["event"].set()

                if request is not None:
                    request["error"] = exc

                logging.error("Buffer error : %s", exc)

            if request is not None:
                request["event"].set()


    def _acquire_triggered_frame(self):
        if self._camera is None or not self._camera.is_streaming():
            raise RuntimeError("Camera stream unreachable.")

        if self._capture_failed:
            raise RuntimeError(
                "Acquisition failed: restart the program before retrying"
            )

        request = {
            "event": threading.Event(),
            "frame": None,
            "error": None,
        }

        exposure_s = float(self._camera.ExposureTime.get()) / 1_000_000
        wait_timeout = max(self._timeout, exposure_s + 2.0)

        with self._frame_lock:
            if self._stream_error is not None:
                raise RuntimeError("Camera stream failed.") from self._stream_error

            self._pending_capture = request

        try:
            # L'attente est préparée AVANT le déclenchement.
            self._camera.TriggerSoftware.run()

            if not request["event"].wait(wait_timeout):
                raise TimeoutError(
                    f"No images received during the {wait_timeout} seconds "
                    "following triggering"
                )

            if request["error"] is not None:
                raise RuntimeError("Image reception failed") from request["error"]

            return request["frame"]

        except BaseException:
            self._capture_failed = True
            raise

        finally:
            with self._frame_lock:
                if self._pending_capture is request:
                    self._pending_capture = None

    def measure(self, object_name: str, exposure_us=None):
        if self._camera is None:
            raise RuntimeError("VimbaX camera is not started")

        import importlib

        vmbpy = importlib.import_module("vmbpy")
        pixel_format = vmbpy.PixelFormat

        with self._camera_lock:
            exposure = self._camera.get_feature_by_name("ExposureTime")

            if exposure_us is not None:
                minimum, maximum = exposure.get_range()

                if (
                    not math.isfinite(exposure_us)
                    or not minimum <= exposure_us <= maximum
                ):
                    raise ValueError(
                        f"Exposition hors limites : {minimum} à {maximum} µs"
                    )

                try:
                    auto = self._camera.get_feature_by_name("ExposureAuto")
                except vmbpy.VmbFeatureError:
                    auto = None

                if auto is not None:
                    auto.set("Off")

                exposure.set(exposure_us)

            applied_exposure_us = float(exposure.get())

            frame = self._acquire_triggered_frame()
            image_frame = frame.convert_pixel_format(pixel_format.Bgr8)
            logging.info("Pixel format : %s", frame.get_pixel_format())
            logging.info(
                "Dimensions : %s × %s",
                frame.get_width(), frame.get_height()
            )

            try:
                logging.info("Status : %s", frame.get_status())
            except ValueError as exc:
                logging.warning("Unrecognized status : %s", exc)

            raw_bytes = bytes(frame.get_buffer())
            image = image_frame.as_opencv_image().copy()
            return {
                "image": image,
                "object": object_name,
                "camera_id": self._camera.get_id(),
                "simulated": False,
                "timestamp": datetime.now().isoformat(),
                "raw_bytes": raw_bytes,
                "raw_pixel_format": frame.get_pixel_format().name,
                "raw_width": frame.get_width(),
                "raw_height": frame.get_height(),
                "raw_size_bytes": len(raw_bytes),
                "raw_validation": "unverified",
                "exposure_time_us": applied_exposure_us,
            }
    
    def stop(self):
        with self._camera_lock:
            try:
                if self._stack is not None:
                    self._stack.close()
            finally:
                self._camera = None
                self._stack = None

# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------
class VimbaXCameraApp:
    """
    MQTT-integrated controller for the VimbaX Camera instrument.

    Publishes the current state to ``status_topic`` every ``status_interval``
    seconds and reacts to ``measure <object_name>`` commands received on
    ``command_topic``.
    """

    def __init__(self,
                 mqtt_config: MQTTConfig,
                 status_topic: str,
                 command_topic: str,
                 measurer: Measurer,
                 measures_dir: str = "measures",
                 status_interval: float = 2.0,
                 complete_hold: float = 0.5,
                 list_exposure_times: list[float] = [1500, 10000, 40000]
                 ):
        self._mqtt_config = mqtt_config
        self._status_topic = status_topic
        self._command_topic = command_topic
        self._measurer = measurer
        self._measures_dir = measures_dir
        self._status_interval = status_interval
        self._complete_hold = complete_hold
        self._list_exposure_times = list_exposure_times

        self._client = None
        self._state = State.INITIALIZING
        self._current_object = None
        self._current_waypoint = None
        self._lock = threading.RLock()
        self._running = False
        self._stop_event = threading.Event()

        self._status_thread = None
        self._process_lock = threading.Lock()
        self._processing_process = None

        # The shared MQTT library invokes this callback on the network
        # thread for every message it receives.
        self._mqtt_config.on_message = self._on_message

    # -- lifecycle ---------------------------------------------------------

    def start(self) -> bool:
        """Connect to the broker and begin the state machine."""
        self._client = MQTTClient(self._mqtt_config)
        if not self._client.start():
            logging.error("Failed to connect to the MQTT broker")
            return False

        try:
            os.makedirs(self._measures_dir, exist_ok=True)
        except OSError:
            self._client.stop()
            self._client = None
            raise
        self._stop_event.clear()
        self._running = True

        # Publish the status periodically.
        self._status_thread = threading.Thread(
            target=self._status_loop, daemon=True, name="status"
        )
        self._status_thread.start()

        # Move out of INITIALIZING in a worker thread so we do not block
        # the (blocking) measurer.start() on the caller.
        threading.Thread(target=self._initialize, daemon=True,
                          name="init").start()
        return True

    def stop(self):
        """Stop the status loop, MQTT client, measurer and processing job."""
        self._running = False
        self._stop_event.set()
        if self._client:
            self._client.stop()
        with self._process_lock:
            process = self._processing_process
        if process is not None and process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            except Exception as exc:
                logging.error("Failed to stop processing job: %s", exc)
        try:
            self._measurer.stop()
        except Exception as e:
            logging.error("Failed to stop camera backend: %s", e)

    def run_forever(self):
        """Block until Ctrl+C (used by ``main``)."""
        try:
            while self._running:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass

    # -- state machine -----------------------------------------------------

    def _set_state(self, state: State, object_name=None, waypoint=None):
        with self._lock:
            self._state = state
            self._current_object = object_name
            self._current_waypoint = waypoint
            logging.info("State -> %s", state.value)
        # Publish every change at once: a short state (e.g. measure_complete)
        # could fall between two periodic publications and never be seen.
        self._publish_status()

    def _current_state(self) -> State:
        with self._lock:
            return self._state

    def _initialize(self):
        """INITIALIZING -> READY."""
        try:
            self._measurer.start()
            # Give the 'initializing' state a moment to be observed.
            if self._stop_event.wait(1.0):
                return
        except Exception as e:
            logging.error("Initialisation failed: %s", e)
            self._set_state(State.ERROR)
            return
        self._set_state(State.READY)

    def _start_measurement(self, object_name: str, position=None, waypoint=None, exposure_us=None):
        """READY -> MEASURING (spawn the acquisition worker)."""
        with self._lock:
            if self._state is not State.READY:
                logging.warning(
                    "Ignoring 'measure %s': not in READY state "
                    "(current=%s)", object_name, self._state.value
                )
                return
            self._state = State.MEASURING
            self._current_object = object_name
            self._current_waypoint = waypoint
        logging.info("Starting measurement of '%s'", object_name)

        thread = threading.Thread(
            target=self._run_measurement, 
            args=(object_name, position, waypoint, exposure_us),
            daemon=True, name="measure"
        )
        thread.start()

    def _run_measurement(self, object_name: str, position=None, waypoint=None, exposure_us=None):
        """Perform the acquisition, then MEASURE_COMPLETE -> READY."""
        # Publish 'measuring' from this thread: this method is started from
        # the MQTT network thread, where a blocking publish must not run.
        self._publish_status()
        list_exposure_times = self._list_exposure_times
        try:
            if exposure_us is not None:
                acquisition_data = self._measurer.measure(object_name, exposure_us=exposure_us)
                self._set_state(State.MEASURE_COMPLETE, object_name=object_name,
                                waypoint=waypoint)
                self._save_measurement(object_name, position, waypoint,
                                    acquisition_data)
                if self._stop_event.wait(self._complete_hold):
                    return

            else:
                for exposure_us in list_exposure_times:
                    acquisition_data = self._measurer.measure(object_name, exposure_us=exposure_us)
                    self._save_measurement(object_name, position, waypoint,
                                        acquisition_data)
                    if self._stop_event.wait(self._complete_hold):
                        return
                self._set_state(State.MEASURE_COMPLETE, object_name=object_name,
                                                    waypoint=waypoint)
        except Exception as e:
            logging.error("Measurement failed: %s", e)
        finally:
            self._set_state(State.READY)

    # -- status publishing --------------------------------------------------

    def _status_loop(self):
        while self._running and not self._stop_event.is_set():
            self._publish_status()
            self._stop_event.wait(self._status_interval)

    def _publish_status(self):
        with self._lock:
            state = self._state
            obj = self._current_object
            waypoint = self._current_waypoint
        payload = json.dumps({
            "state": state.value,
            "object": obj,
            "waypoint": waypoint,
            "timestamp": time.time(),
        })
        # qos=1 so the state is reliably delivered.
        if self._client is not None:
            self._client.publish(self._status_topic, payload, qos=1,
                                 retain=True)

    # -- command handling -----------------------------------------------------

    def _on_message(self, _client, _userdata, msg):
        """MQTT callback: route incoming commands."""
        if msg.topic != self._command_topic:
            return
        payload = msg.payload.decode("utf-8", errors="replace").strip()
        logging.info("Command received on %s: %r", msg.topic, payload)
        self._handle_command(payload)

    def _handle_command(self, payload: str):
        """Parse measure/acquire commands and start one camera grab.

        acquire: object_3; camera pose: [x, y, z, qx, qy, qz, qw]; waypoint_5; exposure_us: exp_time
        The camera pose and the waypoint part are optional.
        """
        exposure_us = None

        if payload.lower().startswith("acquire:"):
            match = re.search(
                r";\s*exposure_us\s*:\s*([^;]+)\s*$",
                payload,
                flags=re.IGNORECASE,
            )

            if match:
                try:
                    exposure_us = float(match.group(1))

                    if not math.isfinite(exposure_us) or exposure_us <= 0:
                        raise ValueError

                except ValueError:
                    logging.warning("Temps d'exposition invalide : %r", payload)
                    return

                payload = payload[:match.start()].rstrip()

        position = None
        waypoint = None
        if payload.lower().startswith("acquire:"):
            parts = payload.split(";")
            object_name = self._parse_object_name(parts[0][len("acquire:"):])
            if not object_name:
                logging.warning("Empty object name in command: %r", payload)
                return
            for part in parts[1:]:
                pose_match = re.fullmatch(
                    r"\s*camera\s+pose\s*:\s*\[([^\]]*)\]\s*",
                    part,
                    flags=re.IGNORECASE,
                )
                waypoint_match = re.fullmatch(r"\s*waypoint_(\d+)\s*", part,
                                              flags=re.IGNORECASE)
                if pose_match:
                    try:
                        values = [float(value.strip())
                                  for value in pose_match.group(1).split(",")]
                        if len(values) != 7 or not all(map(math.isfinite, values)):
                            raise ValueError
                    except ValueError:
                        logging.warning(
                            "Camera pose must contain seven finite numbers "
                            "(x, y, z, qx, qy, qz, qw): %r", payload,
                        )
                        return
                    position = values
                elif waypoint_match:
                    waypoint = int(waypoint_match.group(1))
                else:
                    logging.warning("Invalid part %r in command: %r",
                                    part, payload)
                    return
        elif payload.lower().startswith("start_process:"):
            parts = payload.split(";")
            object_name = self._parse_object_name(parts[0][len("start_process:"):])
            if not object_name:
                logging.warning("Empty object name in command: %r", payload)
                return

            with self._process_lock:
                existing = self._processing_process
                if existing is not None and existing.poll() is None:
                    logging.warning("Photo processing is already running (PID %s)", existing.pid)
                    return

            candidates = (
                os.path.join(SCRIPT_DIR, "run_photogrammetry.sh"),
                os.path.join(PROJECT_DIR,"..", "run_photogrammetry.sh"),
            )
            script_path = next((path for path in candidates if os.path.isfile(path)), None)
            if script_path is None:
                logging.error(
                    "Photo processing script not found. Checked: %s",
                    ", ".join(candidates),
                )
                self._set_state(State.ERROR, object_name=object_name)
                return

            safe_name = self._safe_filename(object_name)
            timestamp = datetime.now().strftime("%Y%m%dT%H%M%S_%f")
            log_dir = self._measures_dir
            os.makedirs(log_dir, exist_ok=True)
            log_path = os.path.join(log_dir, f"processing_{timestamp}.log")

            # self._set_state(State.PROCESSING, object_name=object_name)
            # threading.Thread(
            #     target=self._run_photogrammetry,
            #     args=(script_path, object_name, log_path),
            #     daemon=True,
            #     name="photogrammetry",
            # ).start()
            return
        else:
            try:
                parts = shlex.split(payload)
            except ValueError:
                logging.warning("Could not parse command: %r", payload)
                return
            if not parts or parts[0].lower() != "measure" or len(parts) < 2:
                logging.warning("Unrecognised command: %r", payload)
                return
            object_name = " ".join(parts[1:]).strip()

        self._start_measurement(object_name, position, waypoint, exposure_us)

    def _run_photogrammetry(self, script_path: str, object_name: str,
                            log_path: str) -> None:
        """Run a photogrammetry script outside the MQTT callback thread."""
        try:
            with open(log_path, "w", encoding="utf-8", buffering=1) as log_file:
                log_file.write(f"Object: {object_name}\n")
                log_file.write(f"Script: {script_path}\n")
                log_file.write(f"Started: {datetime.now().isoformat()}\n\n")
                log_file.flush()

                process = subprocess.Popen(
                    ["bash", script_path, object_name],
                    cwd=os.path.dirname(script_path),
                    stdout=log_file,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
                with self._process_lock:
                    self._processing_process = process

                logging.info(
                    "Started photogrammetry PID %s; output: %s",
                    process.pid,
                    log_path,
                )
                returncode = process.wait()
                log_file.write(f"\nFinished: {datetime.now().isoformat()}\n")
                log_file.write(f"Exit status: {returncode}\n")

            if returncode != 0:
                logging.error(
                    "Photogrammetry failed with status %s; see %s",
                    returncode,
                    log_path,
                )
            else:
                logging.info("Photogrammetry completed; log: %s", log_path)

        except Exception as exc:
            logging.exception("Could not start photogrammetry process: %s", exc)
            if self._running:
                self._set_state(State.ERROR, object_name=object_name)
            return
        finally:
            with self._process_lock:
                if self._processing_process is not None:
                    self._processing_process = None

        if self._running and not self._stop_event.is_set():
            if returncode == 0:
                self._set_state(State.READY)
            else:
                self._set_state(State.ERROR, object_name=object_name)

    @staticmethod
    def _parse_object_name(value: str) -> str:
        try:
            return " ".join(shlex.split(value.strip())).strip()
        except ValueError:
            return ""

    # -- persistence --------------------------------------------------------

    def _save_measurement(self, object_name: str, position, waypoint,
                          acquisition_data):
        import cv2

        safe_name = self._safe_filename(object_name)
        output_dir = self._measures_dir
        os.makedirs(output_dir, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%dT%H%M%S_%f")
        if waypoint is None:
            basename = "{}_{}".format(safe_name, timestamp)
        else:
            basename = "{}_wp_{}".format(safe_name, waypoint)
        image_path = os.path.join(output_dir, basename + "_" + str(acquisition_data["exposure_time_us"]) + ".jpg")
        metadata_path = os.path.join(output_dir, basename + "_" + str(acquisition_data["exposure_time_us"]) + ".json")

        image = acquisition_data.get("image")
        if image is None:
            raise ValueError("Camera acquisition did not contain an image")
        if not cv2.imwrite(image_path, image):
            raise OSError("Failed to write camera image to {}".format(image_path))

        raw_path = os.path.join(output_dir, basename + "_" + str(acquisition_data["exposure_time_us"]) + ".raw")
        with open(raw_path, "wb") as raw_file:
            raw_file.write(acquisition_data["raw_bytes"])

        metadata = {
            key: value for key, value in acquisition_data.items()
            if key not in ("image", "raw_bytes")
        }
        metadata.update({
            "object": object_name,
            "position": position,
            "waypoint": waypoint,
            "image_file": os.path.basename(image_path),
            "raw_file": os.path.basename(raw_path),
        })
        with open(metadata_path, "w", encoding="utf-8") as metadata_file:
            json.dump(metadata, metadata_file, indent=2)
            metadata_file.write("\n")
        logging.info("Saved camera measurement to %s and %s",
                     image_path, metadata_path)

    @staticmethod
    def _safe_filename(name: str) -> str:
        safe = re.sub(r'[\x00-\x1f<>:"/\\|?*]', "_", name).strip(" .")
        return (safe[:128] or "measure")
        


# ---------------------------------------------------------------------------
# Config / CLI
# ---------------------------------------------------------------------------
def build_mqtt_config(args) -> MQTTConfig:
    """
    Build the :class:`MQTTConfig` for the application.

    If ``args.config`` points at a YAML file we load it with the shared
    ``load_config`` helper; otherwise we build the config programmatically
    from the CLI arguments.
    """
    if args.config:
        from mqtt_client import load_config
        return load_config(args.config)

    status_topic = args.status_topic or "vimbax/status"
    command_topic = args.command_topic or "vimbax/commands"
    return MQTTConfig(
        broker=args.broker,
        port=args.port,
        client_id="vimbax_cam_app_1",
        keepalive=60,
        clean_session=True,
        verbose=True,
        topics=[
            TopicConfig(topic=status_topic, qos=1, retain=True,
                        direction="send"),
            TopicConfig(topic=command_topic, qos=1, direction="receive"),
        ],
    )


def resolve_topics(args, mqtt_config: MQTTConfig):
    """Resolve app topics from CLI overrides or the loaded MQTT config."""
    send_topics = [topic.topic for topic in mqtt_config.topics
                   if topic.direction in ("send", "both")]
    receive_topics = [topic.topic for topic in mqtt_config.topics
                      if topic.direction in ("receive", "both")]
    status_topic = (args.status_topic or
                    (send_topics[0] if args.config and send_topics
                     else "vimbax/status"))
    command_topic = (args.command_topic or
                     (receive_topics[0] if args.config and receive_topics
                      else "vimbax/commands"))

    for topic in mqtt_config.topics:
        if topic.topic == command_topic:
            if topic.direction == "send":
                topic.direction = "both"
            break
    else:
        mqtt_config.topics.append(
            TopicConfig(topic=command_topic, qos=1, direction="receive")
        )
    return status_topic, command_topic


def build_measurer(args) -> Measurer:
    if args.device == "sim":
        return SimulatedMeasurer(duration=args.measure_duration)
    # The real backend is selected explicitly with --device real.
    return VimbaXSystem(camera_id=args.camera_id, timeout=args.timeout)


def parse_args():
    parser = argparse.ArgumentParser(
        description="VimbaX Camera MQTT application (state machine + status pub)")
    parser.add_argument("--config", default=None,
                        help="Path to a YAML MQTT config file")
    parser.add_argument("--broker", default="localhost",
                        help="MQTT broker address (default: localhost)")
    parser.add_argument("--port", type=int, default=1883,
                        help="MQTT broker port (default: 1883)")
    parser.add_argument("--status-topic", default=None,
                        help="Topic used to publish the state")
    parser.add_argument("--command-topic", default=None,
                        help="Topic used to receive 'measure <object>' commands")
    parser.add_argument("--measures-dir", default=os.path.join(SCRIPT_DIR,
                        "measures"),
                        help="Directory where measurements are saved")
    parser.add_argument("--device", choices=["sim", "real"],
                        default="sim",
                        help="Measurement backend (default: sim)")
    parser.add_argument("--measure-duration", type=float, default=3.0,
                        help="Simulated acquisition duration in seconds")
    parser.add_argument("--camera-id", default=None,
                        help="VimbaX camera ID (default: first accessible camera)")
    parser.add_argument("--timeout", type=float, default=3.0,
                        help="Camera frame timeout in seconds")
    parser.add_argument("--list-exposure", nargs="+", type=float, default=[1500, 10000, 40000],
                            help="List of exposure times in microseconds for the measurement (default: 1500, 10000, 40000)")
    return parser.parse_args()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    args = parse_args()

    # Graceful shutdown on Ctrl+C.
    def _signal_handler(signum, frame):
        print("\n[*] Shutting down...")
        app.stop()
        signal.default_int_handler(signum, frame)

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    mqtt_config = build_mqtt_config(args)
    status_topic, command_topic = resolve_topics(args, mqtt_config)
    measurer = build_measurer(args)

    app = VimbaXCameraApp(
        mqtt_config=mqtt_config,
        status_topic=status_topic,
        command_topic=command_topic,
        measurer=measurer,
        measures_dir=args.measures_dir,
        status_interval=2.0,
        list_exposure_times=args.list_exposure,
    )

    print("=" * 60)
    print("VIMBAX CAMERA MQTT APPLICATION")
    print("=" * 60)
    print(f"  Broker      : {mqtt_config.broker}:{mqtt_config.port}")
    print(f"  Status topic: {status_topic}")
    print(f"  Command topic: {command_topic}")
    print(f"  Device      : {args.device}")
    print(f"  Measures dir: {args.measures_dir}")
    print("-" * 60)

    if not app.start():
        print("[!] Failed to start the MQTT client")
        return 1

    print("[+] Application running. Send a command to the broker, e.g.:")
    print(f"    mosquitto_pub -t '{command_topic}' -m \"measure 'sample_01'\"")
    print("    (or just 'measure sample_01')")
    print("-" * 60)

    app.run_forever()
    app.stop()
    print("[+] Bye!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
