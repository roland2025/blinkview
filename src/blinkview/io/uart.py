# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# Copyright (c) 2026 Roland Uuesoo

from threading import Lock
from time import sleep

from blinkview.core.configurable import configuration_property, override_property
from blinkview.io.BaseReader import BaseReader, DeviceFactory
from blinkview.io.batch_feeder import BatchFeeder


@DeviceFactory.register("serial")
@configuration_property(
    "url",
    type="string",
    default="",
    required=True,
    description="The device path or PySerial URL to connect to (e.g., 'COM3', '/dev/ttyUSB0', or 'socket://192.168.1.5:8080').",
)
@configuration_property(
    "baudrate",
    type="integer",
    default=115200,
    description="The communication speed in bits per second. Typically ignored for pure socket connections.",
)
# @configuration_property(
#     "maxlen",
#     type="integer",
#     default=1_000_000,
#     description="The maximum internal byte buffer size. Prevents memory exhaustion during massive data spikes or downstream pipeline stalls.",
# )
@configuration_property(
    "delay",
    type="integer",
    default=100,
    description="The maximum time (in milliseconds) to hold incoming bytes before flushing a batch downstream. Balances latency against throughput efficiency.",
)
# @configuration_property(
#     "log_rx_tx",
#     type="boolean",
#     default=False,
#     description="When enabled, dumps raw RX/TX hex data to the system log for low-level protocol debugging (WARNING: significantly impacts performance).",
# )
@override_property(
    "logging",
    hidden=False,
    required=True,
    default={"enabled": True, "processor": {"type": "binary"}},
    description="Record the incoming bytes to a session file. The file is not a plain byte dump and not text: each received chunk is stored as a timestamped header followed by its bytes.",
)
@configuration_property(
    "suppress_auto_reset",
    type="boolean",
    default=False,
    description="Keep DTR and RTS low from before the port opens, so a board whose auto-reset circuit hangs on them "
    "(ESP32 DevKits, Arduinos) doesn't reboot when the port opens or closes. The `reset` command still works. Leave "
    "it off for USB CDC devices that only send once DTR is set.",
)
@configuration_property(
    "serial_exclusive",
    type="boolean",
    default=True,
    description="Open the port so no other program can open it at the same time. On Windows a COM port is always "
    "exclusive; on Linux/macOS this stops a flasher (or a second terminal) from silently sharing the port with "
    "blink, which garbles both. Turn off only to share a port on purpose.",
)
@configuration_property(
    "allow_borrow",
    type="boolean",
    default=False,
    description="Lend the port to an external tool on request: `blink borrow COM5 -- pio run -t upload` closes the "
    "port while the command runs and reopens it afterwards. For flashing through the same port the logs come from "
    "(ESP32, Arduino).",
)
@configuration_property(
    "borrow_name",
    type="string",
    default="",
    description="The name a tool borrows this port by. Empty: the port's own name (COM5, ttyUSB0). A path is used as "
    "the borrow file itself.",
)
@configuration_property(
    "borrow_timeout_s",
    type="integer",
    default=120,
    minimum=0,
    description="Take the port back when a borrow has not been returned after this many seconds. 0: never.",
)
@configuration_property(
    "reset_after_return",
    type="boolean",
    default=False,
    description="Reset the device (DTR/RTS) right after the port comes back from a borrow, so its boot log is "
    "captured. Pair it with esptool's `--after no_reset` on the flashing side.",
)
class UARTReader(BaseReader):
    __doc__ = """The primary data ingestion source for serial and UART communication.

* Supports standard local hardware ports (e.g., COM3, /dev/ttyACM0)
* Includes 'suppress_auto_reset' to prevent ESP32/Arduino reboots on connection.
* Connects to raw TCP/IP sockets for network-based serial streams
* Supports RFC2217 remote serial port protocols
* Efficiently batches high-frequency incoming byte streams

Leverages PySerial's URL handler system under the hood, making it highly versatile for both direct hardware debugging and remote telemetry acquisition. Batches are accumulated based on the configured delay to minimize downstream processing overhead."""

    time_syncer_type = "serial_time_syncer"

    type: str
    url: str
    baudrate: int
    maxlen: int
    delay: int
    # log_rx_tx: bool
    suppress_auto_reset: bool

    serial_exclusive: bool
    allow_borrow: bool
    borrow_name: str
    borrow_timeout_s: int
    reset_after_return: bool

    supports_pause = True

    def __init__(self):
        super().__init__()

        self.logging_type = "default"  # Use the default logging mechanism
        self.logging_processor = "binary"

        self._serial_lock = Lock()

        self.serial = None

        self.serial_broken = False

        # Set by the reader thread once it has closed the port for request_pause().
        self._paused = False

        self.logger_send = None

    @classmethod
    def get_config_schema(cls) -> dict:
        # Grab the static, merged schema from BaseConfigurable
        schema = super().get_config_schema()
        from serial.tools.list_ports import comports

        # Dynamically fetch available hardware ports right now
        live_ports = comports()

        # Create arrays for your UI dropdown (enum and descriptions)
        port_names = [p.device for p in live_ports]
        port_descriptions = [p.description for p in live_ports]

        # Always good to add a fallback or let them type a custom socket URL
        port_names.append("socket://localhost:1234")
        port_descriptions.append("TCP Socket Connection")

        # Inject the dynamic data into the 'url' property
        if "url" in schema["properties"]:
            url = schema["properties"]["url"]
            url["enum"] = port_names
            url["enum_tooltips"] = port_descriptions
            url["_allow_custom"] = True

        # Return the newly enriched schema to your UI generator!
        return schema

    def apply_config(self, config: dict):
        # 1. Apply configuration via the parent framework
        changed = super().apply_config(config)

        self.logger_send = self.logger_send or self.logger.child("send")

        return changed

    def run(self):
        # Setup and Localize Lookups
        stop_is_set = self._stop_event.is_set
        stop_wait = self._stop_event.wait  # the retry waits below end at stop()
        time_ns = self.shared.time_ns
        logger = self.logger

        self.logger_state_open.info("0")

        ser = None
        self.serial = None
        feeder = None

        try:
            # msg_size_bytes=20 keeps the ~50 rows/KB density
            feeder = BatchFeeder(self, msg_size_bytes=20)
            push, append, maybe_flush, flush = feeder.push, feeder.append, feeder.maybe_flush, feeder.flush

            while not stop_is_set():
                # Serial Lifecycle Management
                if self.serial_broken:
                    with self._serial_lock:
                        if self.serial is not None:
                            try:
                                self.serial.close()
                            finally:
                                self.serial = None
                                ser = None
                                self.logger_link.warn("Broken, port closed.")
                                self.logger_state_open.warning("0")

                # Paused (the port is lent to an external tool, io/source_borrow.py): keep it
                # closed until request_resume().
                if self._pause_requested:
                    if ser is not None:
                        # Hand over what was read so far, it is not part of what the tool sends.
                        feeder.flush()
                        with self._serial_lock:
                            try:
                                ser.close()
                            finally:
                                ser = None
                                self.serial = None
                                self.logger_state_open.info("0")
                    if not self._paused:
                        self._paused = True
                        self.logger_link.info("Port closed, lent out.")
                        self.logger_state_lent.info("1")
                    sleep(0.05)
                    continue

                if self._paused:
                    self._paused = False
                    self.logger_state_lent.info("0")
                    ser = self.open()
                    if ser is None:
                        stop_wait(1.0)
                        continue
                    _read = ser.read
                    if self.reset_after_return:
                        self.reset_device()

                if ser is None:
                    # Hand on what the port delivered before it was marked broken (send_data(),
                    # reset_device() or is_connected failing on another thread): while it stays
                    # gone nothing else would.
                    flush()
                    ser = self.open()
                    if ser is None:
                        stop_wait(1.0)
                        continue
                    _read = ser.read

                try:
                    # Read Lead Byte (Establish Arrival Timestamp)
                    first_byte = _read(1)
                    now = time_ns()
                    if first_byte:
                        # Start record
                        push(now, first_byte)

                        # Drain what is already buffered and append it (a burst too big for the
                        # batch goes into a new one sized for it). Nothing buffered: back to
                        # read(1), so the next bytes get their own arrival time. Waiting here for
                        # more (read(1024) up to the read timeout) gave every line of up to 100 ms
                        # the first byte's time, a time-sync pong included.
                        waiting = ser.in_waiting
                        if waiting:
                            append(now, _read(waiting))

                    maybe_flush(now)

                except Exception as e:
                    self.logger_link.error("Closed, read error", exc=e)
                    # Dropping the reference does not close the port (_read keeps the object alive),
                    # and Windows opens a COM port exclusively: every reopen got "Access denied".
                    with self._serial_lock:
                        try:
                            ser.close()
                        except Exception as close_error:
                            self.logger_link.warning("Close after the read error failed: %r", close_error)
                        finally:
                            ser = None
                            self.serial = None
                    self.logger_state_open.warning("0")
                    flush()
                    stop_wait(1.0)

        except Exception as e:
            logger.exception("Fatal error in Serial Reader loop", exc=e)
        finally:
            # Final Cleanup
            if feeder is not None:
                feeder.close()
            with self._serial_lock:
                if self.serial is not None:
                    try:
                        self.serial.close()
                    finally:
                        self.serial = None
                        self.logger_link.info("Port closed.")
                        self.logger_state_open.info("0")

    def open(self):
        try:
            from blinkview.parsers.frame_pipeline_parser import FramePipelineParser

            time_ns = self.shared.time_ns

            # sync_state = self._init_sync_engine(anchor_is_boot=True)

            target_parser = next((s for s in self.subscribers if isinstance(s, FramePipelineParser)), None)

            BUF_SIZE = 64 * 1024  # 64KB buffer for incoming serial data

            self.logger_link.info("Opening '%s' at %s baud", self.url, self.baudrate)

            from serial import serial_for_url

            from blinkview.io import urlhandler

            # socket:// through our handler (a byte-counting in_waiting, see
            # io/urlhandler/protocol_socket.py); every other scheme stays pyserial's.
            urlhandler.install()

            # Use PySerial's URL handler (handles socket://, rfc2217://, hwgrep://, etc.)
            ser = serial_for_url(
                self.url,
                baudrate=self.baudrate,
                timeout=self.delay / 1000.0,
                inter_byte_timeout=0.01,
                # pyserial's own lock (flock on POSIX) only keeps out tools that also take it.
                exclusive=True if self.serial_exclusive else None,
                do_not_open=True,
            )
            if self.suppress_auto_reset:
                # Before open(): otherwise pyserial sets both lines inside open(), the bridge
                # applies them one after the other and an ESP32 DevKit's EN dips low - a reboot
                # that lowering them afterwards can't undo. Held low, the close is clean too.
                self.logger.info("Opening with DTR/RTS low")
                ser.dtr = False
                ser.rts = False
            ser.open()
            if self.serial_exclusive:
                self._lock_tty_exclusive(ser)

            with self._serial_lock:
                self.serial = ser
                self.serial_broken = False

            try:
                ser.set_buffer_size(rx_size=BUF_SIZE)
            except Exception as e:
                self.logger.error("Failed to set buffer size. This may not be supported on all platforms.", exc=e)
                pass

            self.logger_link.info("Connected")
            self.logger_state_open.info("1")
            self._mark_ready()

            return ser
        except Exception as e:
            self.logger_link.error("Failed to open serial port.", exc=e)

    def _lock_tty_exclusive(self, ser):
        """TIOCEXCL on a real tty (Linux/macOS): the kernel then refuses every other non-root open
        with EBUSY, also from tools that don't take pyserial's advisory flock - a flasher run
        without `blink borrow` fails cleanly with "port busy" instead of sharing the port. Windows
        COM ports are exclusive already."""
        fd = getattr(ser, "fd", None)
        if fd is None or "://" in self.url:
            return
        try:
            import fcntl
            import termios

            fcntl.ioctl(fd, termios.TIOCEXCL)
        except (ImportError, AttributeError):
            pass
        except OSError as e:
            self.logger_link.warn("Could not lock the port for exclusive use: %s", e)

    def send_data(self, data: str):
        with self._serial_lock:
            if self.serial and self.serial.is_open:
                try:
                    encoded = data.encode()
                    self.logger_send.debug(str(encoded))
                    self.serial.write(encoded)
                except Exception as e:
                    self.logger_link.exception("Failed to send data", exc=e)
                    self.serial_broken = True

    def reset_device(self):
        """
        Triggers a hardware reset by toggling the DTR/RTS lines.
        Matches the logic used by esptool.py for ESP32 boards.
        """
        with self._serial_lock:
            if not self.serial or not self.serial.is_open:
                self.logger.warning("Cannot reset: Serial port is not open.")
                return

            try:
                self.logger.info("Triggering hardware reset sequence...")

                # 1. Pull EN (Reset) low
                # In most ESP32 circuits: RTS high + DTR low = EN low
                self.serial.dtr = False
                self.serial.rts = True
                sleep(0.1)

                # 2. Bring EN (Reset) back high to let the chip boot
                # RTS low + DTR low = EN high, GPIO0 high (Normal Run Mode)
                self.serial.rts = False
                self.serial.dtr = False

                self.logger.info("Reset signal sent.")
            except Exception as e:
                self.logger.error("Failed to perform hardware reset", exc=e)
                self.serial_broken = True

    @property
    def is_connected(self) -> bool:
        if self._paused:
            return False
        with self._serial_lock:
            try:
                return self.serial is not None and self.serial.is_open
            except Exception as e:
                self.logger.error("Failed to check serial connection", exc=e)
                self.serial_broken = True
                return False

    @property
    def is_paused(self) -> bool:
        return self._paused

    def default_borrow_name(self) -> str:
        from blinkview.borrow import name_from_port

        return name_from_port(self.url)

    def get_commands(self) -> list[tuple[str, str]]:
        """Exposes UART runtime capabilities to GUI/CLI layers."""
        return [
            ("reset", "Reset MCU"),
        ]

    def send_command(self, command: str):
        """Processes incoming command strings routed from the UI/CLI layers."""
        command = command.strip()

        self.logger.debug("send_command: %s", command)

        match command:
            case "reset":
                self.logger_link.info("Initiating hardware reset via DTR/RTS toggle.")
                self.reset_device()

            case _:
                # Fall back to raw string transmission over serial
                self.send_data(command)
