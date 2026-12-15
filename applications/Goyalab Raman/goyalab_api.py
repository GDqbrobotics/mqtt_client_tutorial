"""API boundary for the GoyaLab Raman spectrometer.

Instrument-specific communication belongs in this module. The method bodies
are placeholders until the GoyaLab API and connection details are available.
"""

from typing import Any


class GoyaLabAPI:
    """Interface for the future GoyaLab Raman API implementation."""

    def connect(self) -> None:
        """Connect to and prepare the spectrometer."""
        raise NotImplementedError(
            "The GoyaLab Raman API has not been implemented yet"
        )

    def measure(self, sample_id: str) -> dict[str, Any]:
        """Acquire a spectrum and return a JSON-serializable result."""
        raise NotImplementedError(
            "The GoyaLab Raman API has not been implemented yet"
        )

    def close(self) -> None:
        """Release the spectrometer connection."""
        raise NotImplementedError(
            "The GoyaLab Raman API has not been implemented yet"
        )
