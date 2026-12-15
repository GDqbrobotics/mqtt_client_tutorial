#!/usr/bin/env python3
"""MQTT application for the GoyaLab Raman spectrometer."""

import argparse
import json
import logging
import math
import os
import random
import signal
import sys
import threading
import time
from abc import ABC, abstractmethod
from datetime import datetime
from enum import Enum
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, "..", ".."))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from mqtt_client import MQTTClient, MQTTConfig, TopicConfig  # noqa: E402
from goyalab_api import GoyaLabAPI  # noqa: E402


class State(Enum):
    INITIALIZING = "initializing"
    READY = "ready"
    MEASURING = "measuring"
    MEASURE_COMPLETE = "measure_complete"


class Measurer(ABC):
    """Backend contract shared by simulation and the device API."""

    @abstractmethod
    def start(self) -> None:
        """Prepare the backend."""

    @abstractmethod
    def measure(self, sample_id: str) -> dict[str, Any]:
        """Acquire a spectrum and return a JSON-serializable result."""

    @abstractmethod
    def stop(self) -> None:
        """Release the backend."""


class SimulatedMeasurer(Measurer):
    """Generate a synthetic Raman spectrum without requiring hardware."""

    POINT_COUNT = 201
    WAVENUMBER_MIN = 200.0
    WAVENUMBER_MAX = 1800.0
    PEAKS = ((520.0, 90.0), (1000.0, 65.0), (1600.0, 110.0))

    def __init__(self, duration: float = 3.0):
        if duration < 0:
            raise ValueError("Simulation duration cannot be negative")
        self._duration = duration
        self._running = False

    def start(self) -> None:
        self._running = True

    def measure(self, sample_id: str) -> dict[str, Any]:
        if not self._running:
            raise RuntimeError("The simulated measurer has not been started")
        time.sleep(self._duration)

        step = (self.WAVENUMBER_MAX - self.WAVENUMBER_MIN) / (
            self.POINT_COUNT - 1
        )
        peaks = [
            (
                center + random.uniform(-4.0, 4.0),
                amplitude * random.uniform(0.85, 1.15),
            )
            for center, amplitude in self.PEAKS
        ]
        spectrum = []
        for index in range(self.POINT_COUNT):
            wavenumber = self.WAVENUMBER_MIN + index * step
            intensity = 10.0 + random.uniform(0.0, 2.0)
            for center, amplitude in peaks:
                intensity += amplitude * math.exp(
                    -0.5 * ((wavenumber - center) / 12.0) ** 2
                )
            spectrum.append({
                "wavenumber_cm1": round(wavenumber, 2),
                "intensity": round(intensity, 3),
            })

        return {
            "sample_id": sample_id,
            "instrument": "GoyaLab Raman Spectrometer",
            "simulated": True,
            "timestamp": datetime.now().isoformat(),
            "duration_s": self._duration,
            "spectrum": spectrum,
        }

    def stop(self) -> None:
        self._running = False


class GoyaLabMeasurer(Measurer):
    """Delegate real-instrument operations to the isolated API module."""

    def __init__(self, api: GoyaLabAPI | None = None):
        self._api = api if api is not None else GoyaLabAPI()

    def start(self) -> None:
        self._api.connect()

    def measure(self, sample_id: str) -> dict[str, Any]:
        return self._api.measure(sample_id)

    def stop(self) -> None:
        self._api.close()


class GoyaLabRamanApp:
    """MQTT state machine that starts and persists Raman measurements."""

    def __init__(
        self,
        mqtt_config: MQTTConfig,
        status_topic: str,
        command_topic: str,
        measurer: Measurer,
        measures_dir: str = "measures",
        status_interval: float = 2.0,
        complete_hold: float = 0.5,
    ):
        self._mqtt_config = mqtt_config
        self._status_topic = status_topic
        self._command_topic = command_topic
        self._measurer = measurer
        self._measures_dir = measures_dir
        self._status_interval = status_interval
        self._complete_hold = complete_hold

        self._client: MQTTClient | None = None
        self._state = State.INITIALIZING
        self._current_sample: str | None = None
        self._lock = threading.RLock()
        self._running = False
        self._status_thread: threading.Thread | None = None
        self._mqtt_config.on_message = self._on_message

    def start(self) -> bool:
        """Connect to MQTT, then initialize the selected measurement backend."""
        os.makedirs(self._measures_dir, exist_ok=True)
        self._client = MQTTClient(self._mqtt_config)
        if not self._client.start():
            logging.error("Failed to connect to the MQTT broker")
            return False

        self._running = True
        self._status_thread = threading.Thread(
            target=self._status_loop, daemon=True, name="raman-status"
        )
        self._status_thread.start()
        threading.Thread(
            target=self._initialize, daemon=True, name="raman-init"
        ).start()
        return True

    def stop(self) -> None:
        """Stop MQTT publishing and release the measurement backend."""
        self._running = False
        if self._client is not None:
            self._client.stop()
        try:
            self._measurer.stop()
        except Exception as error:
            logging.error("Failed to stop the Raman measurer: %s", error)

    def run_forever(self) -> None:
        """Block until shutdown."""
        try:
            while self._running:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass

    def _initialize(self) -> None:
        try:
            self._measurer.start()
            time.sleep(1.0)
        except Exception as error:
            logging.error("Raman instrument initialization failed: %s", error)
            return
        self._set_state(State.READY)

    def _set_state(self, state: State, sample_id: str | None = None) -> None:
        with self._lock:
            self._state = state
            if sample_id is not None or state is not State.READY:
                self._current_sample = sample_id
        logging.info("State -> %s", state.value)

    def _start_measurement(self, sample_id: str) -> None:
        with self._lock:
            if self._state is not State.READY:
                logging.warning(
                    "Ignoring measurement for '%s': state is %s",
                    sample_id,
                    self._state.value,
                )
                return
            self._state = State.MEASURING
            self._current_sample = sample_id

        logging.info("Starting Raman measurement for '%s'", sample_id)
        threading.Thread(
            target=self._run_measurement,
            args=(sample_id,),
            daemon=True,
            name="raman-measure",
        ).start()

    def _run_measurement(self, sample_id: str) -> None:
        try:
            result = self._measurer.measure(sample_id)
            self._set_state(State.MEASURE_COMPLETE, sample_id)
            self._save_measurement(sample_id, result)
            time.sleep(self._complete_hold)
        except Exception as error:
            logging.error("Raman measurement failed: %s", error)
        finally:
            self._set_state(State.READY)

    def _status_loop(self) -> None:
        while self._running:
            self._publish_status()
            time.sleep(self._status_interval)

    def _publish_status(self) -> None:
        with self._lock:
            state = self._state
            sample_id = self._current_sample
        payload = json.dumps({
            "state": state.value,
            "object": sample_id,
            "timestamp": time.time(),
        })
        if self._client is not None:
            self._client.publish(self._status_topic, payload, qos=1)

    def _on_message(self, client: Any, userdata: Any, msg: Any) -> None:
        if msg.topic != self._command_topic:
            return
        payload = msg.payload.decode("utf-8", errors="replace").strip()
        logging.info("Command received on %s: %r", msg.topic, payload)
        self._handle_command(payload)

    def _handle_command(self, payload: str) -> None:
        try:
            command = json.loads(payload)
        except json.JSONDecodeError:
            logging.warning("Could not parse command: %r", payload)
            return

        if not isinstance(command, dict):
            logging.warning("Unrecognised command: %r", payload)
            return
        if command.get("event") != "measure":
            logging.warning("Unrecognised command: %r", command.get("event"))
            return
        sample_id = command.get("object_id")
        if not isinstance(sample_id, str) or not sample_id.strip():
            logging.warning("Measurement command requires a non-empty object_id")
            return
        self._start_measurement(sample_id.strip())

    def _save_measurement(self, sample_id: str, result: dict[str, Any]) -> None:
        safe_sample_id = self._safe_filename(sample_id)
        try:
            serialized = json.dumps(result, indent=2)
            while True:
                path = self._next_measurement_path(safe_sample_id)
                try:
                    with open(path, "x", encoding="utf-8") as output:
                        output.write(serialized)
                    break
                except FileExistsError:
                    continue
        except (OSError, TypeError, ValueError) as error:
            logging.error(
                "Failed to save Raman measurement for '%s': %s",
                sample_id,
                error,
            )
            return
        logging.info("Measurement for '%s' saved to %s", sample_id, path)

    def _next_measurement_path(self, safe_sample_id: str) -> str:
        """Find the next unused ``<sample>_<number>.json`` path."""
        prefix = safe_sample_id + "_"
        suffixes = []
        for filename in os.listdir(self._measures_dir):
            if not filename.startswith(prefix) or not filename.endswith(".json"):
                continue
            suffix = filename[len(prefix):-len(".json")]
            if suffix.isascii() and suffix.isdecimal():
                suffixes.append(int(suffix))
        next_suffix = max(suffixes, default=-1) + 1
        return os.path.join(
            self._measures_dir, f"{safe_sample_id}_{next_suffix}.json"
        )

    @staticmethod
    def _safe_filename(sample_id: str) -> str:
        invalid_characters = '<>:"/\\|?*'
        for character in invalid_characters:
            sample_id = sample_id.replace(character, "_")
        return sample_id.strip() or "measure"


def build_mqtt_config(args: argparse.Namespace) -> MQTTConfig:
    if args.config:
        from mqtt_client import load_config
        return load_config(args.config)

    return MQTTConfig(
        broker=args.broker,
        port=args.port,
        client_id=f"goyalab_raman_app_{os.getpid()}",
        keepalive=60,
        clean_session=True,
        verbose=True,
        topics=[
            TopicConfig(topic=args.status_topic, qos=1, retain=True,
                        direction="send"),
            TopicConfig(topic=args.command_topic, qos=1, direction="receive"),
        ],
    )


def build_measurer(args: argparse.Namespace) -> Measurer:
    if args.device == "api":
        return GoyaLabMeasurer()
    return SimulatedMeasurer(duration=args.measure_duration)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GoyaLab Raman Spectrometer MQTT application"
    )
    parser.add_argument("--config", default=None,
                        help="Path to a YAML MQTT config file")
    parser.add_argument("--broker", default="localhost",
                        help="MQTT broker address")
    parser.add_argument("--port", type=int, default=1883,
                        help="MQTT broker port")
    parser.add_argument(
        "--status-topic",
        default="automata/subsystem/raman/status",
        help="Topic used to publish the application state",
    )
    parser.add_argument(
        "--command-topic",
        default="automata/subsystem/raman/event",
        help="Topic used to receive measurement commands",
    )
    parser.add_argument(
        "--measures-dir",
        default=os.path.join(SCRIPT_DIR, "measures"),
        help="Directory where measurement results are saved",
    )
    parser.add_argument(
        "--device",
        choices=("sim", "api"),
        default="sim",
        help="Backend to use (the API backend is a placeholder for now)",
    )
    parser.add_argument(
        "--measure-duration",
        type=float,
        default=3.0,
        help="Simulated acquisition duration in seconds",
    )
    args = parser.parse_args()
    if args.measure_duration < 0:
        parser.error("--measure-duration cannot be negative")
    return args


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    args = parse_args()
    app = GoyaLabRamanApp(
        mqtt_config=build_mqtt_config(args),
        status_topic=args.status_topic,
        command_topic=args.command_topic,
        measurer=build_measurer(args),
        measures_dir=args.measures_dir,
    )

    print("=" * 60)
    print("GOYALAB RAMAN MQTT APPLICATION")
    print("=" * 60)
    print(f"  Broker       : {args.broker}:{args.port}")
    print(f"  Status topic : {args.status_topic}")
    print(f"  Command topic: {args.command_topic}")
    print(f"  Device       : {args.device}")
    print(f"  Measures dir : {args.measures_dir}")
    print("-" * 60)

    def shutdown(signum: int, frame: Any) -> None:
        print("\n[*] Shutting down...")
        app.stop()
        if signum == signal.SIGINT:
            raise KeyboardInterrupt

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    if not app.start():
        print("[!] Failed to start the MQTT client")
        return 1

    example = json.dumps({"event": "measure", "object_id": "sample_01"})
    print("[+] Application running. Send a command, e.g.:")
    print(f"    mosquitto_pub -t '{args.command_topic}' -m '{example}'")
    print("-" * 60)

    try:
        app.run_forever()
    finally:
        app.stop()
    print("[+] Bye!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
