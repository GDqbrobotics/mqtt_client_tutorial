"""Adapter for the GoyaLab Raman spectrometer library."""

from datetime import datetime
import importlib.util
import logging
from pathlib import Path
from typing import Any, Callable


RAMAN_LIBRARY = Path(__file__).resolve().parent / "lib_raman_ubuntu" / "raman.py"
PIXEL_COUNT = 800


def _load_raman_class() -> type:
    """Load the bundled library without importing its dependencies in sim mode."""
    spec = importlib.util.spec_from_file_location(
        "_goyalab_vendor_raman", RAMAN_LIBRARY
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load the GoyaLab Raman library: {RAMAN_LIBRARY}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.Raman


class GoyaLabAPI:
    """Connect to the instrument and acquire dark-corrected Raman spectra."""

    def __init__(
        self,
        controller_port: str | None = None,
        laser_port: str | None = None,
        exposure_ms: int = 1000,
        gain: int = 15,
        laser_power_percent: int = 20,
        device_factory: Callable[[], Any] | None = None,
    ):
        if (controller_port is None) != (laser_port is None):
            raise ValueError(
                "Provide both controller_port and laser_port, or neither "
                "to use automatic detection"
            )
        if not 0 <= laser_power_percent <= 100:
            raise ValueError("laser_power_percent must be between 0 and 100")

        self._controller_port = controller_port
        self._laser_port = laser_port
        self._exposure_ms = exposure_ms
        self._gain = gain
        self._laser_power_percent = laser_power_percent
        self._device_factory = device_factory
        self._device: Any | None = None

    def connect(self) -> None:
        """Connect to the spectrometer and apply acquisition settings."""
        if self._device is not None:
            raise RuntimeError("The GoyaLab Raman spectrometer is already connected")

        factory = (
            self._device_factory
            if self._device_factory is not None
            else _load_raman_class()
        )
        device = factory()
        try:
            device.connect(self._controller_port, self._laser_port)
            device.set_enabled(False)
            device.set_power(0)
            device.set_exposure(self._exposure_ms)
            device.set_gain(self._gain)
        except Exception:
            try:
                device.close()
            except Exception:
                logging.exception(
                    "Failed to close Raman device after initialization failure"
                )
            raise
        self._device = device
        logging.info(
            "Connected to GoyaLab Raman spectrometer "
            "(exposure=%d ms, gain=%d, laser=%d%%)",
            self._exposure_ms,
            self._gain,
            self._laser_power_percent,
        )

    def measure(self, sample_id: str) -> dict[str, Any]:
        """Capture a dark frame and laser-on frame; return JSON-safe data."""
        device = self._require_device()
        dark = self._to_counts(device.capture_dark())
        try:
            device.set_power(self._laser_power_percent)
            device.set_enabled(True)
            raw = self._to_counts(device.capture())
        except Exception:
            try:
                self._disable_laser(device)
            except Exception:
                logging.exception("Failed to disable Raman laser after acquisition error")
            raise
        self._disable_laser(device)

        if len(dark) != len(raw):
            raise RuntimeError(
                f"Raman frame lengths differ: dark={len(dark)}, raw={len(raw)}"
            )

        corrected = [signal - background for signal, background in zip(raw, dark)]
        return {
            "sample_id": sample_id,
            "instrument": "GoyaLab Raman Spectrometer",
            "simulated": False,
            "timestamp": datetime.now().isoformat(),
            "exposure_ms": self._exposure_ms,
            "gain": self._gain,
            "laser_power_percent": self._laser_power_percent,
            "pixel_count": len(raw),
            "dark_counts": dark,
            "raw_counts": raw,
            "spectrum": [
                {"pixel": pixel, "intensity": intensity}
                for pixel, intensity in enumerate(corrected)
            ],
        }

    def close(self) -> None:
        """Switch off the laser and close the instrument connection."""
        device, self._device = self._device, None
        if device is None:
            return
        try:
            self._disable_laser(device)
        finally:
            device.close()
        logging.info("Disconnected from GoyaLab Raman spectrometer")

    def _require_device(self) -> Any:
        if self._device is None:
            raise RuntimeError(
                "GoyaLab Raman spectrometer is not connected; call connect() first"
            )
        return self._device

    @staticmethod
    def _to_counts(frame: Any) -> list[int]:
        counts = [int(value) for value in frame]
        if len(counts) != PIXEL_COUNT:
            raise RuntimeError(
                f"Expected {PIXEL_COUNT} Raman pixels, received {len(counts)}"
            )
        return counts

    @staticmethod
    def _disable_laser(device: Any) -> None:
        errors = []
        for operation in (
            lambda: device.set_enabled(False),
            lambda: device.set_power(0),
        ):
            try:
                operation()
            except Exception as error:
                errors.append(error)
        if errors:
            raise RuntimeError(
                "Could not fully switch off the GoyaLab Raman laser: "
                + "; ".join(str(error) for error in errors)
            ) from errors[0]
