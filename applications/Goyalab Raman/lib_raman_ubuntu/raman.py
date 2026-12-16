import ctypes as ct
from operator import index
from pathlib import Path
from threading import RLock

import numpy as np


_Frame = ct.c_uint32 * 800
_ERRORS = {
    -1: "paramètre invalide",
    -2: "erreur de communication série",
    -3: "délai de réception dépassé",
    -4: "trame incorrecte",
    -5: "trame incomplète",
    -6: "mémoire insuffisante",
    -7: "boîtier introuvable",
    -8: "laser introuvable",
    -9: "plusieurs périphériques compatibles, préciser les deux ports série",
}


class RamanError(RuntimeError):
    def __init__(self, operation, code):
        self.code = code
        super().__init__(f"{operation} ({code}) : {_ERRORS.get(code, 'erreur inconnue')}")


def _check(operation, code):
    if code:
        raise RamanError(operation, code)


def _load(path):
    path = Path(path).resolve() if path else Path(__file__).with_name("libraman.so").resolve()
    lib = ct.CDLL(str(path))
    handle = ct.c_void_p
    pixels = ct.POINTER(ct.c_uint32)
    signatures = {
        "raman_open_auto": [ct.POINTER(handle)],
        "raman_open": [ct.POINTER(handle), ct.c_char_p, ct.c_char_p],
        "raman_close": [handle],
        "raman_capture": [handle, pixels, ct.c_size_t],
        "raman_capture_dark": [handle, pixels, ct.c_size_t],
        "raman_decode": [ct.POINTER(ct.c_uint8), ct.c_size_t, pixels, ct.c_size_t],
    }
    for name in ("gain", "power", "enabled", "exposure"):
        signatures["raman_set_" + name] = [handle, ct.c_int]
    for name, args in signatures.items():
        function = getattr(lib, name)
        function.argtypes = args
        function.restype = ct.c_int
    return lib


class Raman:

    def __init__(self, dll_path=None):
        self._lib = _load(dll_path)
        self._handle = ct.c_void_p()
        self._lock = RLock()

    def connect(self, controller=None, laser=None):
        with self._lock:
            if self._handle:
                raise RuntimeError("Raman déjà connecté")
            handle = ct.c_void_p()
            if controller is None and laser is None:
                _check("raman_open_auto", self._lib.raman_open_auto(ct.byref(handle)))
            else:
                ports = (controller, laser)
                if not all(isinstance(p, str) and p and "\x00" not in p for p in ports):
                    raise ValueError("Indiquer les deux ports série")
                _check("raman_open", self._lib.raman_open(
                    ct.byref(handle), controller.encode("ascii"), laser.encode("ascii")))
            self._handle = handle
            return self

    def close(self):
        with self._lock:
            if self._handle:
                handle, self._handle = self._handle, ct.c_void_p()
                _check("raman_close", self._lib.raman_close(handle))

    def __enter__(self):
        with self._lock:
            return self if self._handle else self.connect()

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def _call(self, name, *args):
        with self._lock:
            if not self._handle:
                raise RuntimeError("Raman déconnecté, appeler connect()")
            _check(name, getattr(self._lib, name)(self._handle, *args))

    def _set(self, name, value, maximum):
        value = index(value)
        if not 0 <= value <= maximum:
            raise ValueError(f"{name} doit être compris entre 0 et {maximum}")
        self._call("raman_set_" + name, value)

    def set_exposure(self, ms):
        self._set("exposure", ms, 65535)

    def set_gain(self, gain):
        self._set("gain", gain, 65)

    def set_power(self, percent):
        self._set("power", percent, 100)

    def set_enabled(self, enabled):
        self._set("enabled", enabled, 1)

    def _capture(self, operation):
        frame = _Frame()
        self._call(operation, frame, len(frame))
        return np.ctypeslib.as_array(frame).astype(np.int64)

    def capture_dark(self):
        return self._capture("raman_capture_dark")

    def capture(self):
        return self._capture("raman_capture")

    def decode(self, data):
        raw = (ct.c_uint8 * len(data)).from_buffer_copy(data)
        frame = _Frame()
        _check("raman_decode", self._lib.raman_decode(raw, len(raw), frame, len(frame)))
        return np.ctypeslib.as_array(frame).astype(np.int64)
