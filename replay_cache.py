"""A temporary recording of one complete pass of Discord-ready Opus audio."""

import logging
from struct import Struct
from tempfile import TemporaryFile
from threading import Lock
from time import perf_counter

import discord


MAX_CACHE_BYTES = 64 * 1024 * 1024
PACKETS_PER_SECOND = 50
PACKET_LENGTH = Struct("<H")
log = logging.getLogger("discord.music")


class ReplayCache:
    def __init__(self, max_bytes=MAX_CACHE_BYTES):
        self.max_bytes = max_bytes
        self.complete = False
        self.failed = False
        self._closed = False
        self._file = None
        self._lock = Lock()
        self._size = 0
        self._packet_count = 0
        self._second_offsets = []
        self._readers = 0

    def append(self, packet):
        """Capture one 20 ms media packet on the FFmpeg reader thread."""
        with self._lock:
            if self._closed or self.failed or self.complete:
                return
            record_size = PACKET_LENGTH.size + len(packet)
            if not packet or len(packet) > 0xffff or self._size + record_size > self.max_bytes:
                self._discard_recording("packet or cache size limit reached")
                return
            try:
                if self._file is None:
                    self._file = TemporaryFile()
                written = self._file.write(PACKET_LENGTH.pack(len(packet)) + packet)
                if written != record_size:
                    raise OSError("short write")
            except OSError as error:
                self._discard_recording(error)
                return
            if self._packet_count % PACKETS_PER_SECOND == 0:
                self._second_offsets.append(self._size)
            self._packet_count += 1
            self._size += written

    def finish(self):
        """Make a recording readable after the caller verifies natural completion."""
        with self._lock:
            if self.complete:
                return True
            if self._closed or self.failed or self._packet_count == 0:
                return False
            try:
                self._file.flush()
            except OSError as error:
                self._discard_recording(error)
                return False
            self.complete = True
            return True

    def source(self, start_at=0):
        with self._lock:
            if not self.complete or self._closed:
                raise ValueError("Replay cache is unavailable.")
            if not 0 <= start_at < len(self._second_offsets):
                raise ValueError("Timestamp is outside the cached track.")
            source = CachedOpusSource(self, self._second_offsets[start_at])
            self._readers += 1
            return source

    def close(self):
        with self._lock:
            self._closed = True
            self.complete = False
            self._second_offsets.clear()
            # Turning repeat off lets the current local pass finish.
            if not self._readers:
                self._close_file()

    def _discard_recording(self, reason):
        self.failed = True
        self._second_offsets.clear()
        self._close_file()
        log.info("Replay recording unavailable: %s", reason)

    def _close_file(self):
        if self._file is not None:
            try:
                self._file.close()
            except OSError as error:
                log.warning("Could not close replay recording: %s", error)
            self._file = None

    def _packet_at(self, offset):
        # Separate cursors allow a seek to start while the old voice reader is exiting.
        self._file.seek(offset)
        header = self._file.read(PACKET_LENGTH.size)
        if len(header) != PACKET_LENGTH.size:
            raise OSError("Incomplete replay packet header.")
        length = PACKET_LENGTH.unpack(header)[0]
        packet = self._file.read(length)
        if not length or len(packet) != length:
            raise OSError("Incomplete replay packet.")
        return packet


class CachedOpusSource(discord.AudioSource):
    def __init__(self, cache, offset):
        self._cache = cache
        self._offset = offset
        self._first_packet = None
        self._closed = False
        self._played_packets = 0
        self.hold_audio = False

    def is_opus(self):
        return True

    def prime(self, request_id, path):
        with self._cache._lock:
            if self._closed:
                raise OSError("Replay source closed.")
            self._first_packet = self._cache._packet_at(self._offset)
            return perf_counter()

    @property
    def played_seconds(self):
        return self._played_packets / PACKETS_PER_SECOND

    def read(self):
        with self._cache._lock:
            if self._closed or self._offset == self._cache._size:
                return b""
            if self.hold_audio:
                return discord.opus.OPUS_SILENCE
            packet = self._first_packet or self._cache._packet_at(self._offset)
            self._first_packet = None
            self._offset += PACKET_LENGTH.size + len(packet)
            self._played_packets += 1
            return packet

    def interrupt_open(self):
        self.cleanup()

    def cleanup(self):
        with self._cache._lock:
            if self._closed:
                return
            self._closed = True
            self._cache._readers -= 1
            if self._cache._closed and not self._cache._readers:
                self._cache._close_file()
