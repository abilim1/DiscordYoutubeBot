"""Music playback, stream resolution, and per-server queue control."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass, field, replace
from itertools import count
import json
from math import ceil, isfinite
from pathlib import Path
import random
import shlex
import shutil
import subprocess
import sys
import tempfile
from threading import Condition, Thread
from time import perf_counter, time
from urllib.parse import parse_qs, urlsplit

from aiohttp import ClientError
import discord
import yt_dlp

import messages
from messages import PlaybackState
from replay_cache import CachedOpusSource, ReplayCache
from seek_stream import seekable_media_url


BASE_DIR = Path(__file__).resolve().parent
COOKIE_FILE = BASE_DIR / "cookies.txt"

queues = {}
shuffled_guilds = set()
_queue_sequence = count()
players = {}
current_tracks = {}
voice_locks = {}
idle_timers = {}
PIPE_INPUT_OPTIONS = "-protocol_whitelist pipe,fd -analyzeduration 200000 -probesize 32768"
PROGRESS_INTERVAL = 5
REPLAY_DELAY = 3
IDLE_DISCONNECT_SECONDS = 60


@dataclass(frozen=True)
class ResolvedStream:
    # The selected format can contain a signed URL and cookies.
    info: dict = field(repr=False)
    path: str
    use_cookies: bool

    def expired(self):
        if self.info.get("extractor_key") != "Youtube":
            return False
        query = parse_qs(urlsplit(self.info["url"]).query)
        expires = query.get("expire", [""])[0]
        try:
            return int(expires) <= time()
        except ValueError:
            return False


@dataclass
class TrackRequest:
    url: str
    title: str
    status: discord.Message
    processing_started_at: float
    start_at: int = 0
    status_callback: Callable[["TrackRequest", str], Awaitable[None]] | None = field(
        default=None, kw_only=True, repr=False
    )
    queue_order: int = field(default=0, init=False)
    checkpoint: int = field(init=False)
    duration: float | None = field(default=None, init=False)
    is_live: bool = field(default=False, init=False)
    paused: bool = field(default=False, init=False)
    has_started: bool = field(default=False, init=False)
    was_current: bool = field(default=False, init=False)
    status_error: str | None = field(default=None, init=False)
    repeat_enabled: bool = field(default=False, init=False)
    playback_state: PlaybackState = field(default=PlaybackState.LOADING, init=False)
    processing_stage: str = field(default=messages.FINDING_STREAM, init=False)
    processed_seconds: float | None = field(default=None, init=False)
    _stage_task: asyncio.Task | None = field(default=None, init=False, repr=False)
    replay_cache: ReplayCache | None = field(default=None, init=False, repr=False)
    capture_replay: bool = field(default=False, init=False, repr=False)
    replay_wakeup: asyncio.Event | None = field(default=None, init=False, repr=False)
    source: "MusicSource | CachedOpusSource | None" = field(default=None, init=False, repr=False)
    attempt: asyncio.Task | None = field(default=None, init=False, repr=False)
    next_seek: int | None = field(default=None, init=False)
    resolved_stream: ResolvedStream | None = field(default=None, init=False, repr=False)
    _edit_lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)
    _last_content: str | None = field(default=None, init=False, repr=False)
    _terminal: bool = field(default=False, init=False, repr=False)

    def __post_init__(self):
        self.checkpoint = self.start_at
        self._last_content = getattr(self.status, "content", None)

    @property
    def in_replay_gap(self):
        return self.replay_wakeup is not None

    def discard_audio_cache(self):
        if self.replay_cache is not None:
            self.replay_cache.close()
            self.replay_cache = None

    def apply_metadata(self, info):
        if info.get("title"):
            self.title = info["title"]
        self.is_live = bool(info.get("is_live") or info.get("live_status") == "is_live")
        if self.is_live:
            self.duration = None
        else:
            duration = info.get("duration")
            if isinstance(duration, (int, float)) and isfinite(duration) and duration > 0:
                self.duration = duration

    @property
    def position(self):
        position = self.checkpoint if self.source is None else self.start_at + int(self.source.played_seconds)
        return min(position, int(self.duration)) if self.duration is not None else position

    def seek_error(self, seconds):
        if self.is_live:
            return messages.LIVE_SEEK_UNAVAILABLE
        if self.duration is not None and seconds >= self.duration:
            return messages.track_ends_at(self.duration)
        return None

    async def fail(self, content):
        async with self._edit_lock:
            if not self._terminal:
                self.status_error = content
                self._terminal = True
                await self._edit(content)

    async def show(self, state: PlaybackState, *, detail=None, show_repeat=False):
        async with self._edit_lock:
            if self._terminal:
                return
            if state in (PlaybackState.PLAYING, PlaybackState.PAUSED):
                if self.source is None and not self.in_replay_gap:
                    return
                state = PlaybackState.PAUSED if self.paused else PlaybackState.PLAYING
            self.playback_state = state
            self._terminal = state in (PlaybackState.FINISHED, PlaybackState.SKIPPED, PlaybackState.STOPPED,
                                       PlaybackState.INTERRUPTED)
            await self._edit(self._status_content(state, detail, show_repeat))

    def _status_content(self, state, detail=None, show_repeat=False):
        if state is PlaybackState.QUEUED:
            return messages.queued_message(self.title)
        position = self.position
        if state is PlaybackState.SEEKING:
            position = self.next_seek if self.next_seek is not None else self.start_at
        repeat = self.repeat_enabled if not self._terminal and (self.repeat_enabled or show_repeat) else None
        return messages.status_message(state, self.title, self.url, position, self.duration, self.is_live,
                                       detail, repeat=repeat, processing_stage=self.processing_stage,
                                       processed_seconds=self.processed_seconds)

    def processing(self, stage):
        self.processing_stage = stage
        # Resolve and buffer the audio while Discord edits the status message.
        if self._stage_task is None or self._stage_task.done():
            self._stage_task = asyncio.create_task(self._publish_processing())

    async def _publish_processing(self):
        async with self._edit_lock:
            while (not self._terminal and self.processed_seconds is None
                   and self.playback_state in (PlaybackState.LOADING, PlaybackState.SEEKING)):
                stage = self.processing_stage
                await self._edit(self._status_content(self.playback_state))
                if stage == self.processing_stage:
                    break

    async def _edit(self, content):
        content = content[:2000]
        try:
            if self.status_callback is not None:
                # The shared panel also reflects other tracks; it handles its own edit deduplication.
                await self.status_callback(self, content)
            elif content != self._last_content:
                await self.status.edit(content=content, allowed_mentions=discord.AllowedMentions.none())
        except (discord.HTTPException, ClientError, OSError):
            return
        self._last_content = content


def get_queue(guild_id):
    if guild_id not in queues:
        queues[guild_id] = deque()
    return queues[guild_id]


def is_cookie_error(err):
    text = str(err).lower()
    return (
        "not a bot" in text
        or "cookies are no longer valid" in text
        or "sign in" in text
    )


def ytdlp_opts():
    return {
        "format": "bestaudio[protocol=https][acodec=opus]/bestaudio[protocol=https]/bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "js_runtimes": {"node": {}},
        "cachedir": str(BASE_DIR / "yt-dlp-cache"),
    }


def search_tracks(query):
    opts = {**ytdlp_opts(), "extract_flat": True}
    with yt_dlp.YoutubeDL(opts) as ydl:
        if COOKIE_FILE.is_file():
            ydl.cookiejar.load(str(COOKIE_FILE))
        info = ydl.extract_info(f"ytsearch5:{query}", download=False)
        return [
            (entry["id"], entry.get("title") or entry["id"])
            for entry in (info or {}).get("entries", []) if entry and entry.get("id")
        ]


def resolve_stream(url, *, use_cookies=True, check_formats=False):
    opts = ytdlp_opts()
    if check_formats:
        # yt-dlp's True probes every format. 'selected' checks candidates until a usable one is found.
        opts.update(check_formats="selected", socket_timeout=15, retries=1, fragment_retries=1,
                    external_downloader={"m3u8": "native"})
    with yt_dlp.YoutubeDL(opts) as ydl:
        if use_cookies and COOKIE_FILE.is_file():
            ydl.cookiejar.load(str(COOKIE_FILE))
        info = ydl.extract_info(url, download=False)
        if info and "entries" in info:
            info = next((entry for entry in info["entries"] if entry), None)
        if not info or not (info.get("url") or "").startswith(("https://", "http://")):
            raise RuntimeError("No playable audio stream found.")
        return info


class StreamOpenError(RuntimeError):
    pass


class RetryableStreamOpenError(StreamOpenError):
    pass


class MusicSource(discord.FFmpegOpusAudio):
    # Discord consumes one Opus packet per 20 ms of voice playback.
    BUFFER_PACKETS = 400
    START_PACKETS = 50
    REFILL_PACKETS = 25

    def __init__(self, url, *, before_options, input_stream=None):
        self.input_stream = input_stream
        self.capture = None
        self.capture_eof = False
        self.hold_audio = False
        self._packets = deque()
        self._condition = Condition()
        self._reader = None
        self._closed = False
        self._eof = False
        self._played_packets = 0
        self._refilling = False
        # Stream copy preserves the input packet duration. Discord reads 20 ms at a time.
        super().__init__(url, before_options=before_options,
                         options="-vn -frame_duration 20 -page_duration 20000 -flush_packets 1")

    def _spawn_process(self, args, **kwargs):
        kwargs["stderr"] = subprocess.DEVNULL
        if self.input_stream is not None:
            kwargs["stdin"] = self.input_stream
        return super()._spawn_process(args, **kwargs)

    def prime(self):
        # Preserve the startup error and retry behavior before starting the reader.
        packet = super().read()
        while packet.startswith((b"OpusHead", b"OpusTags")):
            packet = super().read()
        if not packet:
            status = self._process.wait(timeout=2)
            if (status & 0xffffffff) == 0xcccfcb08:  # Windows FFmpeg AVERROR_HTTP_FORBIDDEN
                raise RetryableStreamOpenError("The media server returned HTTP 403.")
            # Linux keeps only the low byte of the exit status. Several FFmpeg errors share 8.
            if sys.platform.startswith("linux") and status == 8:
                raise RetryableStreamOpenError("FFmpeg ended before the first audio frame (exit code 8).")
            raise RuntimeError(f"FFmpeg ended before the first audio frame (exit code {status}).")
        if self.capture is not None:
            self.capture.append(packet)
        with self._condition:
            self._packets.append(packet)
            self._reader = Thread(target=self._fill_buffer, daemon=True)
            self._reader.start()
            self._condition.wait_for(lambda: len(self._packets) >= self.START_PACKETS or self._eof,
                                     timeout=0.25)

    def _fill_buffer(self):
        try:
            while True:
                with self._condition:
                    self._condition.wait_for(lambda: self._closed or len(self._packets) < self.BUFFER_PACKETS)
                    if self._closed:
                        return
                packet = super().read()
                if not packet:
                    if self.capture is not None:
                        # A clean process exit is required even for streams with no known duration.
                        if self._process.wait(timeout=3) != 0:
                            raise RuntimeError("FFmpeg failed before the replay was complete.")
                        self.capture_eof = True
                    return
                if self.capture is not None:
                    self.capture.append(packet)
                with self._condition:
                    self._packets.append(packet)
                    if len(self._packets) == self.START_PACKETS:
                        self._condition.notify_all()
        except Exception as error:
            self._current_error = error
        finally:
            with self._condition:
                self._eof = True
                self._condition.notify_all()

    @property
    def played_seconds(self):
        with self._condition:
            return self._played_packets / 50

    def read(self):
        with self._condition:
            if self._closed or (self._eof and not self._packets):
                return b""
            if self.hold_audio:
                return discord.opus.OPUS_SILENCE
            # Keep voice on its 20 ms clock while waiting. Only real audio advances the song.
            minimum = self.REFILL_PACKETS if self._refilling else 1
            if len(self._packets) < minimum and not self._eof:
                self._refilling = True
                return discord.opus.OPUS_SILENCE
            self._refilling = False
            self._played_packets += 1
            packet = self._packets.popleft()
            self._condition.notify()
            return packet

    def interrupt_open(self):
        self._process.kill()

    def cleanup(self):
        with self._condition:
            if self._closed:
                return
            self._closed = True
            self._condition.notify_all()
        if self._reader is not None and self._reader.is_alive():
            # A reader can be waiting on FFmpeg, or on a full buffer during a pause.
            self._process.kill()
            self._reader.join()
        super().cleanup()


def stream_source(info, start_at=0):
    options = ["-protocol_whitelist", "http,https,tcp,tls,crypto",
               "-rw_timeout", "15000000", "-reconnect", "1", "-reconnect_streamed", "1",
               "-reconnect_delay_max", "5"]
    headers = info.get("http_headers") or {}
    for header, option in (("User-Agent", "-user_agent"), ("Referer", "-referer")):
        if headers.get(header):
            options.extend([option, headers[header]])
    if start_at:
        options.extend(["-ss", str(start_at)])
    return MusicSource(info["url"], before_options=shlex.join(options))


def playback_error(error, default=messages.AUDIO_LOAD_FAILED):
    if is_cookie_error(error):
        return messages.REFRESH_COOKIES
    return default


async def play_source(ctx, vc, source, request, stream, *, open_timeout=20):
    if stream is not None and request.capture_replay and request.repeat_enabled and not request.is_live:
        # Each startup fallback gets its own recording. A disk/size failure disables
        # further recording for this track while allowing its remote repeats to play.
        if request.replay_cache is None or not request.replay_cache.failed:
            request.discard_audio_cache()
            source.capture = request.replay_cache = ReplayCache()
    loop = asyncio.get_running_loop()
    ready = loop.run_in_executor(None, source.prime)
    finished = loop.create_future()
    handed_to_voice = False

    def complete(error):
        if not finished.done():
            finished.set_result(error)

    try:
        done, _ = await asyncio.wait({ready}, timeout=open_timeout)
        if not done:
            raise StreamOpenError("Timed out waiting for the first audio frame.")
        try:
            ready.result()
        except RetryableStreamOpenError:
            raise
        except Exception as error:
            raise StreamOpenError(str(error)) from error
        if ctx.voice_client is not vc or not vc.is_connected():
            raise RuntimeError("Voice disconnected before playback started.")
        source.hold_audio = request.paused
        vc.play(source, after=lambda error: loop.call_soon_threadsafe(complete, error))
        handed_to_voice = True
        request.processed_seconds = perf_counter() - request.processing_started_at
        request.source = source
        if stream is not None and not request.is_live:
            request.resolved_stream = stream
        request.has_started = True
        request.checkpoint = request.start_at
        if request.paused:
            vc.pause()
        next_edit = loop.time() + PROGRESS_INTERVAL
        await request.show(PlaybackState.PLAYING)
        while not finished.done():
            done, _ = await asyncio.wait({finished}, timeout=max(0, next_edit - loop.time()))
            if not done:
                next_edit = loop.time() + PROGRESS_INTERVAL
                if not request.paused:
                    await request.show(PlaybackState.PLAYING)
        error = finished.result()
        if error:
            raise error
        if ctx.voice_client is not vc or not vc.is_connected():
            raise RuntimeError("Voice disconnected during playback.")
        # Extractors often round the duration. A substantially early EOF is recoverable.
        if request.duration is not None and request.start_at + source.played_seconds + 2 < request.duration:
            raise RuntimeError("Audio ended before the expected duration.")
        if getattr(source, "capture", None) is not None and not source.capture_eof:
            raise RuntimeError("Audio ended before the complete replay was received.")
    finally:
        if not handed_to_voice:
            if not ready.done():
                source.interrupt_open()
            await asyncio.gather(ready, return_exceptions=True)
            source.cleanup()
        else:
            if vc.source is source and (vc.is_playing() or vc.is_paused()):
                source.hold_audio = True
                vc.stop()
            request.checkpoint = request.position
            request.source = None


def uses_seek_relay(info):
    return (info.get("extractor_key") == "Youtube" and info.get("protocol") == "https"
            and bool((info.get("downloader_options") or {}).get("http_chunk_size")))


async def play_resolved(ctx, vc, request, stream):
    """Open the selected transport without looking up the watch page again."""
    info = stream.info
    # The same absolute deadline applies to FFmpeg, the range relay, and the yt-dlp pipe.
    # yt-dlp compares it to whole epoch seconds when opening the media.
    available_at = info.get("available_at")
    if available_at is not None:
        remaining = ceil(available_at) - time()
        if remaining > 0:
            request.processing(messages.WAITING_FOR_STREAM)
            await asyncio.sleep(remaining)
            require_voice(ctx, vc)
    request.processing(messages.BUFFERING_AUDIO)
    start_at = request.start_at
    if stream.path == "direct":
        await play_source(ctx, vc, stream_source(info, start_at), request, stream)
        return

    if start_at:
        # A stdout pipe cannot support a demuxer's time/index seeks.
        if uses_seek_relay(info):
            async with AsyncExitStack() as resources:
                relay = seekable_media_url(info, COOKIE_FILE if stream.use_cookies else None)
                try:
                    url = await resources.enter_async_context(relay)
                except OSError as error:
                    raise StreamOpenError("Could not open the seekable audio source.") from error
                source = stream_source({"url": url}, start_at)
                await play_source(ctx, vc, source, request, stream)
        else:
            await play_source(ctx, vc, stream_source(info, start_at), request, stream)
        return

    with tempfile.TemporaryDirectory() as folder:
        args = [sys.executable, "-m", "yt_dlp", "--ignore-config", "--quiet", "--no-progress",
                "--no-playlist", "--socket-timeout", "15", "--retries", "1", "--fragment-retries", "1",
                "--downloader", "m3u8:native", "-o", "-"]
        if stream.use_cookies and COOKIE_FILE.is_file():
            # yt-dlp writes back its cookie jar on exit.
            cookie_copy = Path(folder) / "cookies.txt"
            shutil.copyfile(COOKIE_FILE, cookie_copy)
            args.extend(["--cookies", str(cookie_copy)])
        info_file = Path(folder) / "stream.json"
        info_file.write_text(json.dumps(yt_dlp.YoutubeDL.sanitize_info(info.copy())), encoding="utf-8")
        args.extend(["--load-info-json", str(info_file), "-f", info["format_id"]])
        with subprocess.Popen(
            args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, cwd=folder,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        ) as producer:
            try:
                source = MusicSource("pipe:0", before_options=PIPE_INPUT_OPTIONS,
                                     input_stream=producer.stdout)
                # FFmpeg inherited the read end. Closing our copy also propagates broken pipes.
                producer.stdout.close()
                await play_source(ctx, vc, source, request, stream,
                                  open_timeout=60 if stream.path == "retry" else 20)
                if source.capture is not None:
                    # EOF on FFmpeg's stdout can precede the downloader's exit status.
                    await asyncio.to_thread(producer.wait, timeout=3)
                if producer.poll():
                    raise RuntimeError("The downloader could not finish the audio stream.")
            finally:
                if producer.poll() is None:
                    producer.kill()


class PlaybackInputError(ValueError):
    pass


def validate_start(request):
    if request.start_at:
        error = request.seek_error(request.start_at)
        if error:
            raise PlaybackInputError(error)


def require_voice(ctx, vc):
    if ctx.voice_client is not vc or not vc.is_connected():
        raise RuntimeError("Voice disconnected before playback started.")


async def lookup_stream(request, *, use_cookies=True, check_formats=False):
    request.processing(messages.REFRESHING_STREAM if check_formats else messages.FINDING_STREAM)
    info = await asyncio.to_thread(resolve_stream, request.url, use_cookies=use_cookies, check_formats=check_formats)

    request.apply_metadata(info)
    validate_start(request)
    if check_formats:
        path = "retry"
    elif uses_seek_relay(info) and info.get("vcodec") == "none":
        path = "chunked"
    else:
        path = "direct"

    # Preserve fields needed for byte ranges, cookies and segmented-format retries.
    # Exclude the watch URL so the yt-dlp child cannot start another extraction.
    fields = ("id", "title", "extractor", "extractor_key", "url", "ext", "protocol", "format_id",
              "acodec", "vcodec", "http_headers", "downloader_options", "cookies", "is_live",
              "is_from_start", "fragments", "fragment_base_url", "hls_aes", "extra_param_to_segment_url",
              "extra_param_to_key_url", "manifest_url")
    selected = {key: info[key] for key in fields if key in info}
    available_at = info.get("available_at")
    if isinstance(available_at, (int, float)) and isfinite(available_at):
        selected["available_at"] = available_at
    return ResolvedStream(selected, path, use_cookies)


async def play_track(ctx, vc, request, *, seeking=False, replaying=False):
    request.playback_state = PlaybackState.SEEKING if seeking else PlaybackState.LOADING
    request.processed_seconds = None
    if replaying:
        request.processing_started_at = perf_counter()
    if request.replay_cache is not None and request.replay_cache.complete:
        request.processing(messages.OPENING_REPLAY)
        validate_start(request)
        require_voice(ctx, vc)
        try:
            source = request.replay_cache.source(request.start_at)
        except (OSError, ValueError):
            request.discard_audio_cache()
        else:
            try:
                await play_source(ctx, vc, source, request, None)
                return
            except StreamOpenError:
                request.discard_audio_cache()
    cached = request.resolved_stream if seeking or replaying else None
    if cached is not None:
        validate_start(request)
        require_voice(ctx, vc)
        if not cached.expired():
            try:
                await play_resolved(ctx, vc, request, cached)
                return
            except StreamOpenError:
                # Only a pre-playback failure is eligible for a fresh signed URL.
                require_voice(ctx, vc)
        # Retain the prior credentials/route if another seek cancels this refresh.
        # The cache is replaced only after the new source reaches voice playback.
        stream = await lookup_stream(request, use_cookies=cached.use_cookies, check_formats=True)
        require_voice(ctx, vc)
        if cached.path == "direct":
            stream = replace(stream, path="direct")
        try:
            await play_resolved(ctx, vc, request, stream)
        except StreamOpenError as error:
            # For nonzero seeks without a range relay, both transports use FFmpeg on
            # the same URL. Trying it twice cannot recover a rejected stream.
            if request.start_at and not uses_seek_relay(stream.info):
                raise
            if stream.path == "direct" and not isinstance(error, RetryableStreamOpenError):
                raise
            require_voice(ctx, vc)
            alternative = "retry" if stream.path == "direct" else "direct"
            await play_resolved(ctx, vc, request, replace(stream, path=alternative))
        return

    try:
        stream = await lookup_stream(request)
    except yt_dlp.utils.DownloadError as error:
        message = str(error).lower()
        if not any(text in message for text in ("requested format is not available", "no video formats",
                                                "the page needs to be reloaded")):
            raise
        require_voice(ctx, vc)
        stream = await lookup_stream(request, use_cookies=False, check_formats=True)
    require_voice(ctx, vc)
    if stream.path == "chunked":
        try:
            await play_resolved(ctx, vc, request, stream)
            return
        except StreamOpenError:
            require_voice(ctx, vc)
            stream = replace(stream, path="direct")

    try:
        await play_resolved(ctx, vc, request, stream)
    except RetryableStreamOpenError:
        if stream.path != "direct":
            raise
        require_voice(ctx, vc)
        stream = await lookup_stream(request, use_cookies=True, check_formats=True)
        require_voice(ctx, vc)
        await play_resolved(ctx, vc, request, stream)


def cancel_idle_timer(guild_id):
    timer = idle_timers.pop(guild_id, None)
    if timer is not None and timer[2] is not asyncio.current_task():
        timer[2].cancel()


def refresh_idle_timer(vc, channel=None):
    channel = channel or vc.channel
    if channel is None:
        return
    guild_id = channel.guild.id
    if any(not member.bot for member in channel.members):
        cancel_idle_timer(guild_id)
        return
    timer = idle_timers.get(guild_id)
    if timer is not None and timer[0] is vc and timer[1] == channel.id:
        return
    cancel_idle_timer(guild_id)
    task = asyncio.create_task(disconnect_if_empty(channel.guild, vc, channel.id))
    idle_timers[guild_id] = (vc, channel.id, task)


async def disconnect_if_empty(guild, vc, channel_id):
    try:
        await asyncio.sleep(IDLE_DISCONNECT_SECONDS)
        await disconnect_playback(guild, if_empty=(vc, channel_id))
    except (discord.DiscordException, ClientError, OSError):
        pass
    finally:
        timer = idle_timers.get(guild.id)
        if timer is not None and timer[2] is asyncio.current_task():
            idle_timers.pop(guild.id)


def shuffle_enabled(guild_id):
    return guild_id in shuffled_guilds


async def toggle_shuffle(ctx, *, announce=True):
    guild_id = ctx.guild.id
    async with voice_locks.setdefault(guild_id, asyncio.Lock()):
        enabled = not shuffle_enabled(guild_id)
        pending = queues.get(guild_id)
        ordered = list(pending or ())
        if enabled:
            shuffled_guilds.add(guild_id)
            random.shuffle(ordered)
        else:
            shuffled_guilds.discard(guild_id)
            ordered.sort(key=lambda track: track.queue_order)
        if pending:
            # The player holds this deque while a track runs.
            pending.clear()
            pending.extend(ordered)
    if announce:
        await ctx.send(messages.shuffle_setting(enabled))


async def enqueue(ctx, request):
    guild_id = ctx.guild.id
    async with voice_locks.setdefault(guild_id, asyncio.Lock()):
        if not ctx.author.voice:
            return await request.fail(messages.JOIN_VOICE_FIRST)
        channel = ctx.author.voice.channel
        vc = ctx.voice_client
        if request.status_callback is not None and guild_id not in players and (not vc or vc.channel != channel):
            request.processing(messages.CONNECTING_VOICE)
        try:
            if not vc:
                vc = await channel.connect()
            elif vc.channel != channel:
                await vc.move_to(channel)
        except Exception:
            await request.fail(messages.VOICE_CONNECT_FAILED)
            return
        refresh_idle_timer(vc)
        pending = get_queue(guild_id)
        request.queue_order = next(_queue_sequence)
        if shuffle_enabled(guild_id):
            pending.insert(random.randrange(len(pending) + 1), request)
        else:
            pending.append(request)
        if guild_id not in players:
            players[guild_id] = asyncio.create_task(play_queue(ctx, vc))
        else:
            await request.show(PlaybackState.QUEUED)


async def wait_for_replay(request):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + REPLAY_DELAY
    wakeup = request.replay_wakeup = asyncio.Event()
    try:
        await request.show(PlaybackState.PAUSED if request.paused else PlaybackState.REPLAYING)
        while request.replay_wakeup is wakeup:
            remaining = deadline - loop.time()
            if not request.paused and remaining <= 0:
                return True
            try:
                await asyncio.wait_for(wakeup.wait(), timeout=None if request.paused else remaining)
            except asyncio.TimeoutError:
                continue
            wakeup.clear()
        return False
    finally:
        request.replay_wakeup = None


async def play_with_repeats(ctx, vc, request, *, seeking=False):
    replaying = False
    try:
        while True:
            request.capture_replay = replaying
            await play_track(ctx, vc, request, seeking=seeking, replaying=replaying)
            cache = request.replay_cache
            if replaying and cache is not None and not cache.complete and not cache.failed:
                # Both FFmpeg and any upstream downloader have completed successfully.
                cache.finish()
            if not request.repeat_enabled or request.is_live or not await wait_for_replay(request):
                return
            request.start_at = request.checkpoint = 0
            seeking = False
            replaying = True
    finally:
        request.capture_replay = False
        cache = request.replay_cache
        if cache is not None and not cache.complete and not cache.failed:
            # A seek interrupts this pass; only a full replay from zero is reusable.
            request.discard_audio_cache()


async def play_queue(ctx, vc):
    guild_id = ctx.guild.id
    queue = get_queue(guild_id)
    try:
        while queue and vc.is_connected():
            request = queue.popleft()
            if request.playback_state is PlaybackState.QUEUED:
                request.processing_started_at = perf_counter()
            request.was_current = True
            current_tracks[guild_id] = request
            seeking = False
            try:
                while True:
                    request.attempt = asyncio.create_task(play_with_repeats(ctx, vc, request, seeking=seeking))
                    try:
                        # A stop arriving during a seek must let the old attempt finish its cleanup.
                        await asyncio.shield(request.attempt)
                    except asyncio.CancelledError:
                        if asyncio.current_task().cancelling():
                            if not request.attempt.done() and not request.attempt.cancelling():
                                request.attempt.cancel()
                            await asyncio.gather(request.attempt, return_exceptions=True)
                            raise
                        if request.next_seek is None:
                            await request.show(PlaybackState.SKIPPED)
                            break
                        # Replace only this playback attempt. Its queue slot and paused state persist.
                        request.start_at, request.next_seek = request.next_seek, None
                        seeking = True
                        continue
                    await request.show(PlaybackState.FINISHED)
                    break
            except asyncio.CancelledError:
                await request.show(PlaybackState.STOPPED)
                raise
            except PlaybackInputError as error:
                await request.fail(str(error))
            except Exception as error:
                detail = playback_error(error, default=None)
                await request.show(PlaybackState.INTERRUPTED, detail=detail)
            finally:
                request.attempt = None
                request.resolved_stream = None
                request.discard_audio_cache()
                if current_tracks.get(guild_id) is request:
                    current_tracks.pop(guild_id)
    finally:
        if players.get(guild_id) is asyncio.current_task():
            players.pop(guild_id, None)


async def disconnect_playback(guild, *, if_empty=None):
    queue = None
    try:
        async with voice_locks.setdefault(guild.id, asyncio.Lock()):
            vc = guild.voice_client
            if if_empty is not None:
                expected_vc, channel_id = if_empty
                if vc is not expected_vc or vc.channel is None or vc.channel.id != channel_id:
                    return False
                if any(not member.bot for member in vc.channel.members):
                    return False
            # A voice-leave event can arrive while disconnect() is still running.
            cancel_idle_timer(guild.id)
            shuffled_guilds.discard(guild.id)
            queue = queues.pop(guild.id, None)
            player = players.pop(guild.id, None)
            if player:
                player.cancel()
            try:
                if vc is not None:
                    await vc.disconnect()
            finally:
                if player:
                    await asyncio.gather(player, return_exceptions=True)
            return vc is not None
    finally:
        if queue:
            await asyncio.gather(*(item.show(PlaybackState.STOPPED) for item in queue))


async def stop_current(ctx, *, announce=True):
    disconnected = await disconnect_playback(ctx.guild)
    if announce:
        await ctx.send(messages.STOPPED if disconnected else messages.NO_TRACK_PLAYING)


def active_request(ctx):
    request = current_tracks.get(ctx.guild.id) if ctx.guild else None
    if request is None or request.attempt is None or request.attempt.done():
        return None
    if request.attempt.cancelling() and request.next_seek is None:
        return None
    return request


async def seek_current(ctx, seconds):
    request = active_request(ctx)
    if request is None:
        return await ctx.send(messages.NO_TRACK_PLAYING)
    if not request.has_started:
        return await ctx.send(messages.TRACK_LOADING)
    error = request.seek_error(seconds)
    if error:
        return await ctx.send(error)
    request.next_seek = seconds
    request.processing_started_at = perf_counter()
    if not request.attempt.cancelling():
        request.attempt.cancel()


async def toggle_repeat(ctx):
    request = active_request(ctx)
    if request is None:
        return await ctx.send(messages.NO_TRACK_PLAYING)
    if not request.has_started:
        return await ctx.send(messages.TRACK_LOADING)
    if request.is_live:
        return await ctx.send(messages.LIVE_REPEAT_UNAVAILABLE)
    request.repeat_enabled = not request.repeat_enabled
    if not request.repeat_enabled:
        request.capture_replay = False
        request.discard_audio_cache()
        if request.in_replay_gap:
            request.replay_wakeup.set()
            request.replay_wakeup = None
            return
    await request.show(request.playback_state, show_repeat=True)


async def pause_current(ctx):
    request = active_request(ctx)
    if request is None:
        return await ctx.send(messages.NO_TRACK_PLAYING)
    request.paused = True
    if request.in_replay_gap:
        await request.show(PlaybackState.PAUSED)
    elif request.source is not None and ctx.voice_client:
        request.source.hold_audio = True
        ctx.voice_client.pause()
        await request.show(PlaybackState.PAUSED)


async def resume_current(ctx):
    request = active_request(ctx)
    if request is None:
        return await ctx.send(messages.NO_TRACK_PLAYING)
    request.paused = False
    if request.in_replay_gap:
        request.replay_wakeup.set()
        await request.show(PlaybackState.REPLAYING)
    elif request.source is not None and ctx.voice_client:
        request.source.hold_audio = False
        # Repeated !resume must not reset discord.py's playback clock.
        if ctx.voice_client.is_paused():
            ctx.voice_client.resume()
        await request.show(PlaybackState.PLAYING)


async def skip_current(ctx):
    request = active_request(ctx)
    if request is None:
        return await ctx.send(messages.NO_TRACK_PLAYING)
    request.next_seek = None
    if not request.attempt.cancelling():
        request.attempt.cancel()
