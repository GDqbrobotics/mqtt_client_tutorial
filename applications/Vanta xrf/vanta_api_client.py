#!/usr/bin/env python3
"""
Vanta XRF API Client

A simple Python script to connect to a Vanta XRF instrument and trigger acquisitions.
Supports both USB (OTG) and LAN connections.

Usage:
    python vanta_api_client.py usb
    python vanta_api_client.py lan
    python vanta_api_client.py --ip 192.168.7.2
"""

import sys
import json
import time
import signal
import argparse
import math
import threading
from pathlib import Path
from websocket import (
    create_connection,
    WebSocket,
    WebSocketException,
    WebSocketTimeoutException,
)


class VantaClient:
    """Client for communicating with Vanta XRF instrument via API."""
    
    DEFAULT_USB_PORT = 7860
    DEFAULT_LAN_PORT = 7860
    CONTROLLER_GREETING = "Hi i am a controller"
    READY_MESSAGE = "Server ready to receive commands."
    CONNECTION_TIMEOUT = 5
    HEARTBEAT_INTERVAL = 1
    TEST_START_TIMEOUT = 15
    TEST_STOP_TIMEOUT = 30
    DOCUMENTED_COMMANDS = {
        "get-image": {"id": 115, "requires_params": True},
        "refresh-hardware-configuration": {
            "id": 211,
            "params_null": True,
            "response": False,
            "notification_id": 131,
        },
        "set-system-time": {"id": 230, "requires_params": True},
        "pet-watchdog": {"id": 244, "params_null": True, "response": False},
        "get-faults": {"id": 253},
        "clear-faults": {"id": 254},
        "login": {"id": 301, "requires_login_prompt": True},
        "get-user-list": {"id": 317},
        "logout": {"id": 319},
        "shutdown": {
            "id": 405,
            "response": False,
            "confirmation": "SHUTDOWN",
        },
        "start-test": {"id": 601},
        "stop-test": {"id": 602},
        "set-test-info-field": {"id": 604, "requires_params": True},
        "start-cal-check": {
            "id": 606,
            "confirmation": "yes",
        },
        "get-method-list": {"id": 701},
        "get-current-method": {"id": 702},
        "set-current-method": {"id": 703, "requires_params": True},
        "set-method-display-settings": {
            "id": 738,
            "requires_params": True,
            "response": False,
        },
        "get-grade-match-settings": {"id": 744, "params_null": True},
        "set-grade-match-settings": {
            "id": 745,
            "requires_params": True,
            "response": False,
        },
        "get-user-factor-template-list": {"id": 750},
        "set-active-user-factor": {
            "id": 756,
            "requires_params": True,
            "response": False,
        },
        "get-active-user-factor": {"id": 757, "params_null": True},
        "get-beam-configuration": {"id": 771, "params_optional": True},
        "set-beam-configuration": {"id": 772, "requires_params": True},
        "set-cloud-settings": {"id": 778, "requires_params": True},
        "get-hardware-status": {"id": 210},
    }
    
    def __init__(self, connection_type="usb", host=None):
        """
        Initialize the Vanta client.
        
        Args:
            connection_type: "usb" or "lan"
            host: IP address for LAN connection (required for lan type)
        """
        self.connection_type = connection_type
        self.host = host
        self.ws = None
        self.connected = False
        self.logged_in = False
        self.test_running = False
        self.latest_result = None
        self._test_started_at = None
        self._packet_id = 0
        self._send_lock = threading.Lock()
        self._heartbeat_stop_event = threading.Event()
        self._heartbeat_thread = None
        
        # Default host for USB connection (usually discovered automatically)
        if connection_type == "usb" and not host:
            self.host = "192.168.7.2"  # Default USB address
        elif connection_type == "lan" and not host:
            print("Error: Host IP address required for LAN connection")
            print("Usage: python vanta_api_client.py lan --ip 192.168.7.2")
            sys.exit(1)
    
    def discover_device(self):
        """
        Attempt to discover the Vanta device on the network.
        Returns the device IP address if found, None otherwise.
        """
        print("\n[*] Scanning for Vanta device...")
        
        # For USB connections, the device is typically at a fixed address
        # through the OTG port
        if self.connection_type == "usb":
            print("[*] USB connection: using default address 192.168.7.2")
            return self.host
        
        # For LAN connections, try to discover via ARP or ping
        if self.connection_type == "lan":
            import subprocess
            try:
                # Common Vanta IP ranges to scan
                ranges = ["192.168.7.x", "192.168.1.x", "10.0.0.x"]
                
                for range_base in ranges:
                    for i in range(1, 256):
                        ip = f"{range_base}.{i}"
                        # Simple ping check
                        try:
                            result = subprocess.run(
                                ["ping", "-c", "1", "-W", "1", ip],
                                capture_output=True,
                                text=True,
                                timeout=2
                            )
                            if result.returncode == 0:
                                # Check if it responds to our connection attempt
                                try:
                                    test_ws = create_connection(
                                        f"ws://{ip}:{self.DEFAULT_LAN_PORT}/"
                                    )
                                    test_ws.close()
                                    print(f"[*] Found Vanta device at {ip}")
                                    return ip
                                except:
                                    continue
                        except:
                            continue
            except Exception as e:
                print(f"[!] Network scan failed: {e}")
            
            print("[!] Device not found on common networks")
            return None
        
        return self.host
    
    def connect(self):
        """
        Establish WebSocket connection to the Vanta instrument.
        """
        print("\n[*] Connecting to Vanta instrument...")
        
        # For USB connections, we can use the OTG port directly
        if self.connection_type == "usb":
            print("[*] Using OTG/USB connection")
            print(f"[*] Connecting to {self.host}:{self.DEFAULT_USB_PORT}")
        else:
            print(f"[*] Connecting to {self.host}:{self.DEFAULT_LAN_PORT}")
        
        try:
            # Use websocket-client library (pip install websocket-client)
            uri = f"ws://{self.host}:{self.DEFAULT_LAN_PORT}/"
            self.ws = create_connection(uri)

            previous_timeout = self.ws.gettimeout()
            try:
                self.ws.settimeout(self.CONNECTION_TIMEOUT)
                self.ws.send(self.CONTROLLER_GREETING)
                print(f"[*] Sent controller greeting: {self.CONTROLLER_GREETING}")
                status = self.ws.recv()
            except WebSocketTimeoutException:
                print("[!] No controller-ready response received from the Vanta")
                self.ws.close()
                self.ws = None
                return False
            finally:
                if self.ws:
                    self.ws.settimeout(previous_timeout)

            if isinstance(status, bytes):
                status = status.decode("utf-8", errors="replace")
            status = status.strip()
            if status != self.READY_MESSAGE:
                if not status and not self.ws.connected:
                    print("[!] Vanta closed the WebSocket after the greeting without sending a status")
                else:
                    print(f"[!] Vanta is not ready to receive commands: {status!r}")
                self.ws.close()
                self.ws = None
                self.connected = False
                return False

            self.connected = True
            print("[+] Connection established; Vanta is ready to receive commands")
            self.start_heartbeat()
            return True
            
        except WebSocketException as e:
            print(f"[!] WebSocket error: {e}")
            return False
        except Exception as e:
            print(f"[!] Connection failed: {e}")
            return False
    
    def send_command(self, command, wait_for_response=True, log=True):
        """
        Send a JSON command to the instrument.
        
        Args:
            command: Dictionary containing the command structure
            
        Returns:
            Response dictionary or None if failed
        """
        try:
            with self._send_lock:
                if not self.ws or not self.connected:
                    print("[!] Not connected")
                    return None
                self._packet_id += 1
                command = {**command, "id": self._packet_id}
                # Send as binary (as specified in documentation)
                self.ws.send_binary(json.dumps(command).encode('utf-8'))
            logged_command = command
            params = command.get("params")
            if isinstance(params, dict) and "password" in params:
                logged_command = {
                    **command,
                    "params": {**params, "password": "[REDACTED]"},
                }
            if log:
                print(f"[*] Sent: {json.dumps(logged_command)}")
            
            if wait_for_response:
                return self._receive_response(
                    expected_command_id=command.get("commandId"),
                    expected_id=command.get("id"),
                )
            return True
            
        except WebSocketException as e:
            print(f"[!] Send error: {e}")
            return None
        except Exception as e:
            print(f"[!] Command error: {e}")
            return None
    
    def _receive_response(
        self, timeout=5, expected_command_id=None, expected_id=None
    ):
        """
        Receive and parse the response from the instrument.
        
        Args:
            timeout: Maximum time to wait for response
            
        Returns:
            Parsed JSON response or None
        """
        deadline = time.monotonic() + timeout
        previous_timeout = self.ws.gettimeout()

        try:
            while time.monotonic() < deadline:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.ws.settimeout(remaining)
                try:
                    message = self.ws.recv()
                except WebSocketTimeoutException:
                    break

                try:
                    response = json.loads(message)
                except json.JSONDecodeError:
                    print("[!] Received a non-JSON WebSocket message; waiting for response")
                    continue

                if not isinstance(response, dict):
                    print("[!] Received a non-object JSON message; waiting for response")
                    continue

                command_id = response.get("commandId")
                response_id = response.get("id")
                if (
                    expected_command_id is not None
                    and (
                        command_id != expected_command_id
                        or (
                            expected_id is not None
                            and response_id != expected_id
                        )
                    )
                ):
                    if command_id == 403:
                        self._handle_notification(response)
                    else:
                        print(
                            "[*] Ignoring unrelated response "
                            f"(commandId={command_id}, id={response_id})"
                        )
                    continue

                return response

            print(
                f"[!] Response timeout: no matching response for commandId="
                f"{expected_command_id}, id={expected_id} within {timeout:g}s"
            )
            return None
        except WebSocketException as e:
            # Connection closed or another WebSocket error
            print(f"[!] WebSocket receive error: {e}")
            return None
        finally:
            self.ws.settimeout(previous_timeout)
    
    def login(self, user_id="Administrator", password="0000"):
        """
        Authenticate with the instrument.
        
        Args:
            user_id: User ID to log in as
            password: User password
            
        Returns:
            True if login successful, False otherwise
        """
        print(f"\n[*] Logging in as '{user_id}'...")
        
        command = {
            "commandId": 301,
            "id": 1,
            "params": {
                "userId": user_id,
                "password": password
            }
        }
        
        response = self.send_command(command)
        
        if not response:
            print("[!] Login failed - no response")
            return False
        
        if "error" in response:
            print(f"[!] Login failed: {response.get('error', {}).get('errorString', 'Unknown error')}")
            return False
        
        print(f"[+] Logged in as {response.get('params', {}).get('userId', user_id)}")
        self.logged_in = True
        return True
    
    def clear_faults(self):
        """
        Clear any existing faults on the instrument.
        """
        print("\n[*] Clearing faults...")
        
        command = {
            "commandId": 254,
            "id": 1,
            "params": {}
        }
        
        response = self.send_command(command)
        if response:
            print("[+] Faults cleared")
        else:
            print("[!] Failed to clear faults")

    def _request_api_data(self, command_id, description):
        """Send a parameterless query and display its response."""
        print(f"\n[*] Requesting {description}...")
        response = self.send_command({
            "commandId": command_id,
            "id": 1,
            "params": {},
        })
        if response:
            print(json.dumps(self._redact_sensitive_data(response), indent=2))
        else:
            print(f"[!] No response for {description}")
        return response

    def run_documented_command(self, command_name, params):
        """Run a documented API command and display its matching response."""
        command_spec = self.DOCUMENTED_COMMANDS[command_name]
        command_id = command_spec["id"]

        if command_name == "pet-watchdog":
            if self.heartbeat():
                print("[+] Watchdog heartbeat sent")
            return None
        if command_name == "clear-faults":
            self.clear_faults()
            return None
        if command_name == "start-test":
            return self.start_test()
        if command_name == "stop-test":
            self.stop_test()
            return None
        if command_name == "start-cal-check":
            return self.start_cal_check()

        command = {
            "commandId": command_id,
            "params": params,
        }
        response_expected = command_spec.get("response", True)
        send_result = self.send_command(
            command,
            wait_for_response=response_expected,
        )
        response = send_result if response_expected else None

        notification_id = command_spec.get("notification_id")
        if notification_id is not None and self.connected:
            response = self._receive_response(
                expected_command_id=403,
                expected_id=notification_id,
            )

        if response:
            self._print_api_response(command_name, response)
            if command_name == "logout":
                self.logged_in = False
        elif response_expected or notification_id is not None:
            print(f"[!] No matching response received for {command_name}")
        elif send_result:
            print("[*] Command sent; the API documents no direct response")
        else:
            print(f"[!] Failed to send {command_name}")

        if command_name == "shutdown":
            self.connected = False
        return response

    def _print_api_response(self, command_name, response):
        safe_response = self._redact_sensitive_data(response)
        params = response.get("params")
        if command_name == "get-image" and isinstance(params, dict):
            image_hex = params.get("imageBuff")
            if image_hex:
                try:
                    image_bytes = bytes.fromhex(image_hex)
                except (TypeError, ValueError) as error:
                    print(f"[!] Invalid imageBuff returned by instrument: {error}")
                else:
                    test_id = str(params.get("testId", "unknown"))
                    safe_test_id = "".join(
                        character
                        for character in test_id
                        if character.isalnum() or character in "-_"
                    ) or "unknown"
                    image_path = Path(
                        f"vanta_image_{safe_test_id}_{int(time.time())}.jpg"
                    )
                    image_path.write_bytes(image_bytes)
                    safe_response["params"]["imageBuff"] = (
                        f"[saved to {image_path.name}; {len(image_bytes)} bytes]"
                    )
                    print(f"[+] Image saved to {image_path.resolve()}")
        print(json.dumps(safe_response, indent=2))

    @classmethod
    def _redact_sensitive_data(cls, value):
        if isinstance(value, dict):
            return {
                key: (
                    "[REDACTED]"
                    if key.lower() == "password"
                    else cls._redact_sensitive_data(item)
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [cls._redact_sensitive_data(item) for item in value]
        return value

    def get_hardware_status(self):
        """Request hardware status using the producer sample's command."""
        return self._request_api_data(210, "hardware status")

    def get_faults(self):
        """Request active instrument faults."""
        return self._request_api_data(253, "faults")

    def get_user_list(self):
        """Request the instrument's configured user list."""
        return self._request_api_data(317, "user list")

    def get_method_list(self):
        """Request the instrument's available methods."""
        return self._request_api_data(701, "method list")

    def get_current_method(self):
        """Request the currently selected method."""
        return self._request_api_data(702, "current method")

    def get_image(self, image_file_name):
        """Fetch an instrument image and return its decoded JPEG bytes."""
        if not isinstance(image_file_name, str) or not image_file_name:
            print("[!] Cannot fetch image: invalid instrument filename")
            return None

        print(f"[*] Downloading instrument image: {image_file_name}")
        response = self.send_command({
            "commandId": 115,
            "params": {"xrfString": image_file_name},
        })
        if not response:
            print(f"[!] No image response for {image_file_name}")
            return None

        error = response.get("error")
        if error:
            message = (
                error.get("errorString", "Unknown error")
                if isinstance(error, dict)
                else str(error)
            )
            print(f"[!] Instrument rejected image request: {message}")
            return None

        params = response.get("params")
        image_hex = params.get("imageBuff") if isinstance(params, dict) else None
        if not isinstance(image_hex, str):
            print(f"[!] Image response did not contain imageBuff: {image_file_name}")
            return None

        try:
            image_bytes = bytes.fromhex(image_hex)
        except ValueError as error:
            print(f"[!] Invalid imageBuff for {image_file_name}: {error}")
            return None

        if not image_bytes.startswith(b"\xff\xd8"):
            print(f"[!] Image data is not a JPEG: {image_file_name}")
            return None
        return image_bytes

    def set_beam_configuration(self):
        """Send the beam configuration and allow the instrument time to process it."""
        params = {
            "testEnd": "maxTime",
            "alloyPlusOptions": {
                "singleBeamNoLE": False,
                "singleBeamWithLE": False,
                "smartSort": False,
                "twoBeamsAlways": True,
            },
            "beams": [
                {"beam": "Beam1", "min": 0, "max": 20},
                {"beam": "Beam2", "min": 0, "max": 10},
            ],
        }
        print("\n[*] Applying beam configuration...")
        sent = self.send_command({
            "commandId": 772,
            "params": params,
        }, wait_for_response=False)
        if not sent:
            print("[!] Failed to send beam configuration")
            return False

        print("[*] Beam configuration sent; waiting for processing...")
        time.sleep(10.0)  # Allow time for the command to be processed
        print("[*] Processing wait complete; the API did not confirm the change")
        return True

    def start_test(self):
        """Start an XRF test without blocking for a command response."""
        print("\n[*] Starting XRF test...")
        if self.test_running:
            print("[!] A test is already running")
            return False

        self.latest_result = None
        self._test_started_at = None
        self.test_running = False
        sent = self.send_command(
            {"commandId": 601, "params": {}},
            wait_for_response=False,
        )

        if sent:
            print("[+] Test command sent")
            self.test_running = True
            return True

        print("[!] Failed to send test command")
        return False

    def measure(self, exposure_seconds=5):
        """Run a measurement for the requested exposure duration."""
        if (
            not isinstance(exposure_seconds, (int, float))
            or not math.isfinite(exposure_seconds)
            or exposure_seconds <= 0
        ):
            print("[!] Exposure time must be a positive number of seconds")
            return False
        if not self.start_test():
            return False
        return self.wait_for_result(stop_after=exposure_seconds)

    def start_cal_check(self):
        """Start a calibration check and track its result notifications."""
        print("\n[*] Starting calibration check...")
        if self.test_running:
            print("[!] A test is already running")
            return False

        self.latest_result = None
        self._test_started_at = None
        self.test_running = False
        response = self.send_command({
            "commandId": 606,
            "params": {},
        }, wait_for_response=False)
        if response:
            print("[+] Calibration check command sent")
            self.test_running = True
            return True

        print("[!] Failed to start calibration check")
        return False
    
    def stop_test(self):
        """Request that the current XRF test stop."""
        print("\n[*] Stopping XRF test...")
        sent = self.send_command(
            {"commandId": 602, "params": {}},
            wait_for_response=False,
        )
        if sent:
            print("[+] Stop command sent")
            return True

        print("[!] Failed to send stop command")
        return False
    
    def heartbeat(self):
        """
        Send a Pet Watchdog command to keep the connection alive.
        """
        command = {
            "commandId": 244,
            "params": None
        }
        
        return self.send_command(command, wait_for_response=False, log=False)

    def start_heartbeat(self):
        """Send watchdog heartbeats for the lifetime of the connection."""
        if self._heartbeat_thread and self._heartbeat_thread.is_alive():
            return

        self._heartbeat_stop_event.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name="vanta-watchdog",
            daemon=True,
        )
        self._heartbeat_thread.start()
        print(
            f"[*] Pet Watchdog running every {self.HEARTBEAT_INTERVAL}s "
            "until disconnect"
        )

    def _heartbeat_loop(self):
        while self.connected and not self._heartbeat_stop_event.is_set():
            if not self.heartbeat():
                if self.connected:
                    print("[!] Pet Watchdog failed; stopping background heartbeats")
                return
            if self._heartbeat_stop_event.wait(self.HEARTBEAT_INTERVAL):
                return

    def close(self):
        """Stop background heartbeats and close the WebSocket connection."""
        self.connected = False
        self._heartbeat_stop_event.set()
        if self._heartbeat_thread and self._heartbeat_thread is not threading.current_thread():
            self._heartbeat_thread.join(timeout=self.CONNECTION_TIMEOUT)
        if self.ws:
            try:
                self.ws.close()
            except WebSocketException as e:
                print(f"[!] WebSocket close error: {e}")
            finally:
                self.ws = None
    
    def wait_for_result(self, stop_after=None):
        """Wait for a test to stop, optionally stopping after an exposure time."""
        if not self.ws or not self.connected:
            print("[!] Not connected")
            return False

        print("\n[*] Waiting for test completion...")
        previous_timeout = self.ws.gettimeout()
        start_deadline = time.monotonic() + self.TEST_START_TIMEOUT
        stop_deadline = None
        stop_requested = False
        stopped = False

        try:
            self.ws.settimeout(0.25)
            while self.connected and self.test_running:
                now = time.monotonic()
                if stop_after is not None and not stop_requested:
                    if self._test_started_at is None and now >= start_deadline:
                        print("[!] No test-start notification; stopping the test")
                        if not self.stop_test():
                            break
                        stop_requested = True
                        stop_deadline = now + self.TEST_STOP_TIMEOUT
                    elif (
                        self._test_started_at is not None
                        and now - self._test_started_at >= stop_after
                    ):
                        print(f"[*] Exposure time reached ({stop_after:g}s)")
                        if not self.stop_test():
                            break
                        stop_requested = True
                        stop_deadline = now + self.TEST_STOP_TIMEOUT
                elif (
                    stop_requested
                    and stop_deadline is not None
                    and now >= stop_deadline
                ):
                    print("[!] Timed out waiting for the test-stopped notification")
                    break

                self._listen_for_notification()
                if not self.test_running:
                    stopped = True
        except KeyboardInterrupt:
            print("\n[*] Interrupted by user")
            if self.test_running:
                stop_requested = self.stop_test()
                stop_deadline = (
                    time.monotonic() + self.TEST_STOP_TIMEOUT
                    if stop_requested
                    else None
                )
                while (
                    self.connected
                    and self.test_running
                    and stop_requested
                    and time.monotonic() < stop_deadline
                ):
                    self._listen_for_notification()
                stopped = not self.test_running
        finally:
            self.ws.settimeout(previous_timeout)

        self._print_latest_result()
        return stopped
    
    def _listen_for_notification(self):
        """
        Listen for notifications from the instrument in a non-blocking way.
        """
        if not self.ws or not self.connected:
            return
        
        try:
            data = json.loads(self.ws.recv())
        except WebSocketTimeoutException:
            return
        except WebSocketException as e:
            print(f"[!] WebSocket receive error: {e}")
            print("[!] Connection lost")
            self.connected = False
            return
        except json.JSONDecodeError:
            print("[!] Received a non-JSON WebSocket message while listening")
            return

        if not isinstance(data, dict):
            print("[!] Received a non-object JSON WebSocket message while listening")
        elif data.get("commandId") == 403:
            self._handle_notification(data)
        elif data.get("commandId") == 301:
            print(f"[+] Login confirmed: {data.get('params', {}).get('userId', 'Unknown')}")

    def _handle_notification(self, data):
        notification_id = data.get("id")
        params = data.get("params") or {}

        if notification_id == 200:  # Test Started
            print("[+] Test started")
            self.test_running = True
            self._test_started_at = time.monotonic()
        elif notification_id == 201:  # Test Stopped
            result_data = params.get("stopReason", "Unknown")
            result_code = params.get("stopReasonInt")
            print(f"[+] Test stopped: {result_data} (code: {result_code})")
            self.test_running = False
        elif notification_id == 206:  # Result Received
            result = params.get("result")
            if isinstance(result, dict):
                self.latest_result = result
                if self._test_started_at is None:
                    self._test_started_at = time.monotonic()
        elif notification_id == 207:  # Exposure Status
            print(
                f"[*] Exposure {params.get('exposureNum', '?')} of "
                f"{params.get('maxExposures', '?')}, "
                f"elapsed: {params.get('elapsedTime', '?')}s"
            )
        elif notification_id == 209:  # Error During Test
            safe_params = self._redact_sensitive_data(params)
            print(f"[!] Error during test: {json.dumps(safe_params)}")
        elif notification_id == 100:  # System Status
            status = params.get("systemStatus", "Unknown")
            print(f"[*] System status: {status}")

    def _print_latest_result(self):
        if not self.latest_result:
            print("[!] No chemistry result was received")
            return

        result = self.latest_result
        analysis = result.get("analysis")
        if not isinstance(analysis, dict):
            analysis = {}

        print("\n[+] LATEST RESULT:")
        print(f"    Method: {analysis.get('methodDispName', 'Unknown')}")
        print(f"    Test ID: {analysis.get('testId', 'N/A')}")
        print(f"    Date/Time: {analysis.get('testDateTime', 'N/A')}")

        chemistry = result.get("chemistry")
        if not isinstance(chemistry, list) or not chemistry:
            print("[!] No chemistry elements were included in the result")
            return
        print("\n  RAW RESULT:")
        print(result)
        print("\n")
        print("\n    Chemistry:")
        for element in chemistry:
            if not isinstance(element, dict):
                continue
            name = element.get("elementName", "Unknown")
            concentration = element.get("concentration", "N/A")
            # if isinstance(concentration, (int, float)):
            #     concentration = f"{concentration:.2f}%"
            # else:
            #     concentration = str(concentration)
            print(f"      {name}: {str(concentration)}")


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Vanta XRF API Client - Connect and trigger acquisitions"
    )
    parser.add_argument(
        "connection_type",
        nargs="?",
        choices=["usb", "lan"],
        default="usb",
        help="Connection type: usb (OTG) or lan (network)"
    )
    parser.add_argument(
        "--ip",
        default=None,
        help="IP address of the Vanta instrument (required for lan, optional for usb)"
    )
    
    args = parser.parse_args()
    
    # Set up signal handlers for graceful shutdown
    def signal_handler(sig, frame):
        print("\n[*] Shutting down...")
        client.close()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Initialize client
    client = VantaClient(
        connection_type=args.connection_type,
        host=args.ip
    )
    
    # Discover device
    host = client.discover_device()
    
    if not host:
        print("\n[!] Could not find Vanta device")
        print("\nTroubleshooting:")
        print("  - For USB: Ensure the OTG cable is connected properly")
        print("  - For LAN: Verify the IP address and network connectivity")
        sys.exit(1)
    
    # Connect to instrument
    if not client.connect():
        sys.exit(1)
    
    # Login
    if not client.login():
        print("\n[!] Login failed. Check credentials.")
        client.close()
        sys.exit(1)

    # Clear any existing faults
    client.clear_faults()
    
    # Main interaction loop
    print("\n" + "="*60)
    print("VANTA XRF API CLIENT")
    print("="*60)
    print("\nConnection type: {}".format(client.connection_type))
    print("Instrument: {}".format(host))
    print("\nCommands: measure [seconds], status, faults, clear-faults,")
    print("          configure-beams, start-cal-check, help, exit")
    print("\nEnter 'help' to list available commands.")
    print("-"*60)
    
    try:
        while True:
            try:
                user_input = input("\n> ").strip()
            except (EOFError, KeyboardInterrupt):
                print("\n[*] Exiting...")
                break

            if not user_input:
                continue

            parts = user_input.split(maxsplit=1)
            command_name = parts[0].lower()
            params_text = parts[1] if len(parts) == 2 else None

            if command_name in ("help", "h", "?"):
                print("\nCommands:")
                print("  measure [seconds]  Start, measure, stop, and show the latest result (default: 5s)")
                print("  status             Show hardware status")
                print("  faults             Show active fault codes")
                print("  clear-faults       Clear active faults")
                print("  configure-beams    Send optional beam configuration (may take 10s)")
                print("  start-cal-check    Run a calibration check")
                print("  help               Show this list")
                print("  exit               Close the connection")
                print("\nFor handheld calibration checks, place an SS316 check sample.")

            elif command_name == "exit":
                print("\n[*] Closing connection...")
                break

            elif command_name == "measure":
                if params_text:
                    try:
                        exposure_seconds = float(params_text)
                    except ValueError:
                        print("[!] Usage: measure [seconds]")
                        continue
                else:
                    exposure_seconds = 5
                client.measure(exposure_seconds)

            elif command_name == "status":
                if params_text:
                    print("[!] Usage: status")
                    continue
                client.get_hardware_status()

            elif command_name == "faults":
                if params_text:
                    print("[!] Usage: faults")
                    continue
                client.get_faults()

            elif command_name == "clear-faults":
                if params_text:
                    print("[!] Usage: clear-faults")
                    continue
                client.clear_faults()

            elif command_name == "configure-beams":
                if params_text:
                    print("[!] Usage: configure-beams")
                    continue
                client.set_beam_configuration()

            elif command_name == "start-cal-check":
                if params_text:
                    print("[!] Usage: start-cal-check")
                    continue
                print("[!] For handheld units, place an SS316 check sample before continuing.")
                if input("Start calibration check? Type yes to confirm: ").strip().lower() == "yes":
                    if client.start_cal_check():
                        client.wait_for_result()
                else:
                    print("[*] Calibration check cancelled")

            else:
                print(f"[!] Unknown command: '{parts[0]}'. Type 'help' for available commands.")
    except Exception as e:
        print("\n[!] Unexpected error: {}".format(e))
    
    finally:
        # Cleanup
        client.close()
        print("\n[*] Goodbye!")


if __name__ == "__main__":
    main()
