import json
import re
import asyncio
import logging
import shlex
import shutil
import subprocess
import sys
import tempfile
from time import perf_counter
from dataclasses import dataclass, field
from itertools import chain
from pathlib import Path
from collections import deque
from threading import Condition, Thread

import discord
from discord.ext import commands
import yt_dlp


class MusicHelpCommand(commands.DefaultHelpCommand):
    async def send_bot_help(self, mapping):
        entries = {}
        for command in await self.filter_commands(chain.from_iterable(mapping.values()), sort=True):
            usage = f"{self.context.clean_prefix}{command.name} {command.signature}".rstrip()
            line = f"`{usage}`"
            if command.short_doc:
                line += f" — {command.short_doc}"
            entries[command.name] = line

        bottom_order = ("skip", "stop", "pause", "resume", "cookies", "help")
        bottom = [entries.pop(name) for name in bottom_order if name in entries]
        sections = ["\n".join(entries.values()), "\n".join(bottom)]
        await self.get_destination().send("\n\n".join(filter(None, sections)))


intents = discord.Intents.default()
intents.message_content = True

bot = commands.Bot(command_prefix="!", intents=intents, help_command=MusicHelpCommand(
    command_attrs={"help": "List commands or show how to use one."},
))

BASE_DIR = Path(__file__).resolve().parent
COOKIE_FILE = BASE_DIR / "cookies.txt"

queues = {}
players = {}
current_tracks = {}
voice_locks = {}
pending_choices = {}
music_log = logging.getLogger("discord.music")
PIPE_INPUT_OPTIONS = "-protocol_whitelist pipe,fd -analyzeduration 200000 -probesize 32768"


@dataclass
class TrackRequest:
    url: str
    title: str
    status: discord.Message
    selected_at: float
    loading_started_at: float = field(init=False, repr=False)
    pending_stage: str | None = field(default=None, init=False)
    stage_task: asyncio.Task | None = field(default=None, init=False)

    def stage(self, detail):
        prefix = f'Loading "{self.title[:1850]}"' if self.title != self.url else "Loading"
        self.pending_stage = f"{prefix} — {detail}"
        if self.stage_task is None or self.stage_task.done():
            self.stage_task = asyncio.create_task(self.show_stages())

    async def show_stages(self):
        while self.pending_stage is not None:
            # Skip fleeting stages and keep Discord edits off the audio startup path.
            await asyncio.sleep(0.4)
            content, self.pending_stage = self.pending_stage, None
            if content is not None:
                await self.edit(content)

    async def update(self, content):
        self.pending_stage = None
        if self.stage_task is not None:
            await asyncio.shield(self.stage_task)
        await self.edit(content)

    async def edit(self, content):
        try:
            await self.status.edit(content=content[:2000], allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            music_log.warning("Could not edit playback status %s", self.status.id)

COOKIE_HELP = (
    "YouTube blocked this request — the saved cookies are expired or rotated.\n"
    "Refresh them like this:\n"
    "1. Open a **private/incognito** window\n"
    "2. Sign in to YouTube\n"
    "3. In that same tab, open https://www.youtube.com/robots.txt\n"
    "4. Export **youtube.com** cookies with the **Get cookies.txt LOCALLY** extension\n"
    "5. Replace `cookies.txt` in the bot folder with that file\n"
    "6. Close the incognito window (don't browse YouTube in it again)\n"
    "7. Run `!play` again — no bot restart needed"
)


def get_queue(guild_id):
    if guild_id not in queues:
        queues[guild_id] = deque()
    return queues[guild_id]


def clean_error(err):
    text = re.sub(r"\x1b\[[0-9;]*m", "", str(err))
    text = re.sub(r"ERROR:\s*", "", text).strip()
    return text[:1500]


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


def resolve_stream(url):
    with yt_dlp.YoutubeDL(ytdlp_opts()) as ydl:
        if COOKIE_FILE.is_file():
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
        self._packets = deque()
        self._condition = Condition()
        self._reader = None
        self._closed = False
        self._eof = False
        self._played_packets = 0
        self._silence_packets = 0
        self._total_silence_packets = 0
        # Stream copy preserves the input packet duration. Discord reads 20 ms at a time.
        super().__init__(url, before_options=before_options,
                         options="-vn -frame_duration 20 -page_duration 20000 -flush_packets 1")

    def _spawn_process(self, args, **kwargs):
        if self.input_stream is not None:
            kwargs["stdin"] = self.input_stream
        return super()._spawn_process(args, **kwargs)

    def prime(self, request_id, path):
        self._request_id = request_id
        self._path = path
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
        first_frame_at = perf_counter()
        with self._condition:
            self._packets.append(packet)
            self._reader = Thread(target=self._fill_buffer, name=f"music-buffer-{request_id}", daemon=True)
            self._reader.start()
            self._condition.wait_for(lambda: len(self._packets) >= self.START_PACKETS or self._eof,
                                     timeout=0.25)
        return first_frame_at

    def _fill_buffer(self):
        try:
            while True:
                with self._condition:
                    self._condition.wait_for(lambda: self._closed or len(self._packets) < self.BUFFER_PACKETS)
                    if self._closed:
                        return
                packet = super().read()
                if not packet:
                    return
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

    def read(self):
        with self._condition:
            if self._closed or (self._eof and not self._packets):
                return b""
            # Keep voice on its 20 ms clock while waiting. Only real audio advances the song.
            minimum = self.REFILL_PACKETS if self._silence_packets else 1
            if len(self._packets) < minimum and not self._eof:
                self._silence_packets += 1
                self._total_silence_packets += 1
                if self._silence_packets == 10:
                    music_log.warning("request=%s path=%s audio underrun at %.2fs", self._request_id,
                                      self._path, self._played_packets * 0.02)
                return discord.opus.OPUS_SILENCE
            if self._silence_packets >= 10:
                music_log.info("request=%s path=%s audio resumed after %.2fs of silence", self._request_id,
                               self._path, self._silence_packets * 0.02)
            self._silence_packets = 0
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
        if self._reader is not None:
            music_log.info("request=%s path=%s audio summary played=%.2fs buffer_silence=%.2fs",
                           self._request_id, self._path, self._played_packets * 0.02,
                           self._total_silence_packets * 0.02)
        super().cleanup()


def stream_source(info):
    options = ["-protocol_whitelist", "http,https,tcp,tls,crypto",
               "-rw_timeout", "15000000", "-reconnect", "1", "-reconnect_streamed", "1",
               "-reconnect_delay_max", "5"]
    headers = info.get("http_headers") or {}
    for header, option in (("User-Agent", "-user_agent"), ("Referer", "-referer")):
        if headers.get(header):
            options.extend([option, headers[header]])
    return MusicSource(info["url"], before_options=shlex.join(options))


def playback_error(error):
    return COOKIE_HELP if is_cookie_error(error) else clean_error(error)


@bot.listen("on_message")
async def receive_choice(message):
    if not message.guild:
        return
    key = (message.guild.id, message.channel.id, message.author.id)
    pending = pending_choices.get(key)
    if pending:
        reply, choices = pending
        number = message.content.strip()
        if not reply.done() and number in choices:
            reply.set_result(choices[number])


async def select_track(ctx, query, key):
    choices = {}
    reply = asyncio.get_running_loop().create_future()
    pending_choices[key] = (reply, choices)
    try:
        async with ctx.typing():
            tracks = await asyncio.to_thread(search_tracks, query)
        if reply.cancelled():
            return
        if not tracks:
            await ctx.send("No YouTube results found.")
            return
        cards = []
        for number, (video_id, title) in enumerate(tracks, 1):
            url = f"https://www.youtube.com/watch?v={video_id}"
            choices[str(number)] = (url, title)
            card = discord.Embed(title=f"{number}. {title[:200]}", url=url)
            card.set_thumbnail(url=f"https://i.ytimg.com/vi/{video_id}/default.jpg")
            cards.append(card)

        prompt = f"{ctx.author.mention}, reply with a number within 60 seconds."
        if ctx.bot_permissions.embed_links:
            await ctx.send(prompt, embeds=cards, allowed_mentions=discord.AllowedMentions.none())
        else:
            lines = [f"{i}. {discord.utils.escape_markdown(title[:160])}"
                     for i, (_, title) in choices.items()]
            await ctx.send("\n".join([prompt, *lines]), allowed_mentions=discord.AllowedMentions.none())
        return await asyncio.wait_for(reply, timeout=60)
    except asyncio.TimeoutError:
        await ctx.send("Selection expired. Run `!play` to search again.")
    except asyncio.CancelledError:
        if not reply.cancelled():
            raise
    finally:
        if key in pending_choices and pending_choices[key][0] is reply:
            del pending_choices[key]


@bot.command(usage="<song name or URL>")
async def play(ctx, *, query: str):
    """Search YouTube or queue a track by link."""
    if not ctx.guild or not ctx.author.voice:
        return await ctx.send("Join a voice channel first!")
    key = (ctx.guild.id, ctx.channel.id, ctx.author.id)
    previous = pending_choices.pop(key, None)
    if previous:
        previous[0].cancel()

    query = query.strip().strip("<>")
    if re.match(r"^(?:(?:www|m|music)\.)?(?:youtube\.com|youtu\.be)/", query, re.I):
        query = "https://" + query
    if query.lower().startswith(("https://", "http://")):
        track = (query, query)
    else:
        try:
            track = await select_track(ctx, query, key)
        except Exception as error:
            return await ctx.send(playback_error(error))
        if not track:
            return

    guild_id = ctx.guild.id
    selected_at = perf_counter()
    url, title = track
    loading = f'Loading "{title[:1850]}" — Selection received' if title != url else "Loading — Link received"
    status = await ctx.send(loading, allowed_mentions=discord.AllowedMentions.none())
    request = TrackRequest(url, title, status, selected_at)
    async with voice_locks.setdefault(guild_id, asyncio.Lock()):
        if not ctx.author.voice:
            return await request.update("Join a voice channel to play your selection.")
        channel = ctx.author.voice.channel
        vc = ctx.voice_client
        try:
            if not vc:
                request.stage("Connecting to your voice channel")
                vc = await channel.connect()
            elif vc.channel != channel:
                request.stage("Moving to your voice channel")
                await vc.move_to(channel)
        except Exception as error:
            await request.update(f"Could not join voice: {clean_error(error)}")
            return
        get_queue(guild_id).append(request)
        if guild_id not in players:
            players[guild_id] = asyncio.create_task(play_queue(ctx, vc))
        else:
            request.stage("Waiting in queue")


async def play_source(ctx, vc, source, request, *, path="direct", open_timeout=20):
    loop = asyncio.get_running_loop()
    opened_at = perf_counter()
    ready = loop.run_in_executor(None, source.prime, request.status.id, path)
    stages = {
        "direct": "FFmpeg is reading the first audio frame",
        "chunked": "yt-dlp is fetching audio for FFmpeg",
        "retry": "yt-dlp is retrying the stream. FFmpeg is waiting for audio",
    }
    request.stage(stages[path])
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
            first_frame_at = ready.result()
        except RetryableStreamOpenError:
            raise
        except Exception as error:
            raise StreamOpenError(str(error)) from error
        music_log.info("request=%s path=%s first-frame wait=%.3fs", request.status.id,
                       path, first_frame_at - opened_at)
        if ctx.voice_client is not vc or not vc.is_connected():
            raise RuntimeError("Voice disconnected before playback started.")
        vc.play(source, after=lambda error: loop.call_soon_threadsafe(complete, error))
        handed_to_voice = True
        playing_at = perf_counter()
        music_log.info("request=%s path=%s selection to playing=%.3fs", request.status.id,
                       path, playing_at - request.selected_at)
        elapsed = playing_at - request.loading_started_at
        await request.update(f'Playing "{request.title[:1900]}" - {elapsed:.2f} sec')
        error = await finished
        if error:
            raise error
    finally:
        if not handed_to_voice:
            if not ready.done():
                source.interrupt_open()
            await asyncio.gather(ready, return_exceptions=True)
            source.cleanup()
        elif vc.source is source and (vc.is_playing() or vc.is_paused()):
            vc.stop()


def describe_ytdlp_error(diagnostics, status, request_id):
    size = diagnostics.seek(0, 2)
    diagnostics.seek(max(0, size - 16384))
    lines = diagnostics.read().decode("utf-8", errors="replace").splitlines()
    errors = [line for line in lines if "ERROR:" in line.upper()]
    last = (errors or lines or ["No diagnostic text"])[-1]
    last = re.sub(r"https?://\S+", "[URL]", clean_error(last), flags=re.I)
    last = re.sub(r"(?i)\b(cookie|authorization|token|signature|sig)\s*[:=].*", r"\1=[redacted]", last)
    music_log.warning("request=%s yt-dlp exit=%s detail=%s", request_id, status, last[:500])
    details = "\n".join(errors[-1:] or lines[-3:]).lower()
    if "403" in details or "forbidden" in details:
        return "YouTube denied yt-dlp's media request (HTTP 403)."
    if "sign in" in details or "not a bot" in details:
        return "YouTube requested sign-in while fetching audio."
    if "format is not available" in details or "no video formats" in details:
        return "yt-dlp found no downloadable audio format."
    if "timed out" in details or "timeout" in details:
        return "yt-dlp timed out reading from the media server."
    if "connection reset" in details or "connection was closed" in details:
        return "The media connection closed while yt-dlp was reading audio."
    if "bytes read" in details or "content too short" in details:
        return "yt-dlp received only part of the expected audio data."
    return f"yt-dlp could not deliver the audio stream (exit code {status}). Console reference: {request_id}."


async def play_ytdlp(ctx, vc, request, *, use_cookies, info=None):
    with tempfile.TemporaryDirectory() as folder:
        args = [sys.executable, "-m", "yt_dlp", "--ignore-config", "--quiet", "--no-progress",
                "--no-playlist", "--socket-timeout", "15", "--retries", "1", "--fragment-retries", "1",
                "-o", "-"]
        if use_cookies and COOKIE_FILE.is_file():
            # yt-dlp writes back its cookie jar on exit.
            cookie_copy = Path(folder) / "cookies.txt"
            shutil.copyfile(COOKIE_FILE, cookie_copy)
            args.extend(["--cookies", str(cookie_copy)])
        if info is not None:
            # Hand off exactly the selected signed stream, headers, and extractor's HTTP range size.
            # Exclude alternate formats and the watch URL so the child cannot repeat the lookup.
            fields = ("id", "title", "extractor", "extractor_key", "url", "ext", "protocol", "format_id",
                      "acodec", "vcodec", "http_headers", "downloader_options", "cookies")
            selected = {key: info[key] for key in fields if key in info}
            info_file = Path(folder) / "stream.json"
            info_file.write_text(json.dumps(selected), encoding="utf-8")
            args.extend(["--load-info-json", str(info_file), "-f", info["format_id"]])
            path = "chunked"
        else:
            opts = ytdlp_opts()
            args.extend(["--check-formats", "--js-runtimes", "node", "--cache-dir", opts["cachedir"],
                         "--downloader", "m3u8:native", "-f", opts["format"], "--", request.url])
            path = "retry"
        with tempfile.TemporaryFile(dir=folder) as diagnostics, subprocess.Popen(
            args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=diagnostics, cwd=folder,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        ) as producer:
            try:
                source = MusicSource("pipe:0", before_options=PIPE_INPUT_OPTIONS,
                                     input_stream=producer.stdout)
                # FFmpeg inherited the read end. Closing our copy also propagates broken pipes.
                producer.stdout.close()
                try:
                    await play_source(ctx, vc, source, request, path=path, open_timeout=60 if info is None else 20)
                except Exception as error:
                    if producer.poll():
                        detail = describe_ytdlp_error(diagnostics, producer.returncode, request.status.id)
                        if isinstance(error, StreamOpenError):
                            raise StreamOpenError(detail) from error
                        raise RuntimeError(detail) from error
                    raise
                if producer.poll():
                    raise RuntimeError(describe_ytdlp_error(diagnostics, producer.returncode, request.status.id))
            finally:
                if producer.poll() is None:
                    producer.kill()


async def play_track(ctx, vc, request):
    started = perf_counter()
    request.loading_started_at = started
    request.stage("yt-dlp is finding the audio stream")
    music_log.info("request=%s selection to lookup=%.3fs", request.status.id, started - request.selected_at)
    try:
        try:
            info = await asyncio.to_thread(resolve_stream, request.url)
        finally:
            music_log.info("request=%s YouTube lookup=%.3fs", request.status.id, perf_counter() - started)
    except yt_dlp.utils.DownloadError as error:
        message = str(error).lower()
        if not any(text in message for text in ("requested format is not available", "no video formats",
                                                 "the page needs to be reloaded")):
            raise
        if ctx.voice_client is not vc or not vc.is_connected():
            raise RuntimeError("Voice disconnected before playback started.")
        music_log.info("request=%s retry after extractor error", request.status.id)
        await play_ytdlp(ctx, vc, request, use_cookies=False)
        return
    if ctx.voice_client is not vc or not vc.is_connected():
        raise RuntimeError("Voice disconnected before playback started.")
    if request.title == request.url and info.get("title"):
        request.title = info["title"]
    if info.get("extractor_key") == "Youtube":
        music_log.info("request=%s youtube_id=%s format=%s protocol=%s", request.status.id,
                       info.get("id"), info.get("format_id"), info.get("protocol"))
        chunk_size = (info.get("downloader_options") or {}).get("http_chunk_size")
        if chunk_size and info.get("protocol") == "https" and info.get("vcodec") == "none":
            try:
                await play_ytdlp(ctx, vc, request, use_cookies=True, info=info)
                return
            except StreamOpenError as error:
                if ctx.voice_client is not vc or not vc.is_connected():
                    raise RuntimeError("Voice disconnected before playback started.") from error
                music_log.warning("request=%s chunked stream failed before playback; trying direct FFmpeg",
                                  request.status.id)
    try:
        await play_source(ctx, vc, stream_source(info), request)
    except RetryableStreamOpenError as error:
        if ctx.voice_client is not vc or not vc.is_connected():
            raise RuntimeError("Voice disconnected before playback started.")
        music_log.info("request=%s retrying direct stream with yt-dlp: %s", request.status.id, error)
        await play_ytdlp(ctx, vc, request, use_cookies=True)


async def play_queue(ctx, vc):
    guild_id = ctx.guild.id
    queue = get_queue(guild_id)
    try:
        while queue and vc.is_connected():
            request = queue.popleft()
            track = asyncio.create_task(play_track(ctx, vc, request))
            current_tracks[guild_id] = track
            try:
                await track
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    await request.update(f'Stopped "{request.title[:1900]}"')
                    raise
                await request.update(f'Skipped "{request.title[:1900]}"')
            except Exception as error:
                await request.update(f"Playback error: {playback_error(error)}")
            finally:
                if current_tracks.get(guild_id) is track:
                    current_tracks.pop(guild_id)
    finally:
        if players.get(guild_id) is asyncio.current_task():
            players.pop(guild_id, None)


@bot.command()
@commands.guild_only()
async def stop(ctx):
    guild_id = ctx.guild.id
    for key in list(pending_choices):
        if key[0] == guild_id:
            pending_choices.pop(key)[0].cancel()
    async with voice_locks.setdefault(guild_id, asyncio.Lock()):
        queue = queues.pop(guild_id, None)
        player = players.pop(guild_id, None)
        if player:
            player.cancel()
        if ctx.voice_client:
            await ctx.voice_client.disconnect()
            await ctx.send("Stopped.")
        else:
            await ctx.send("Not in voice.")
    if queue:
        await asyncio.gather(*(item.update(f'Stopped "{item.title[:1900]}"') for item in queue))


@bot.command()
async def pause(ctx):
    if ctx.voice_client and ctx.voice_client.is_playing():
        ctx.voice_client.pause()
        await ctx.send("⏸️ Paused.")


@bot.command()
async def resume(ctx):
    if ctx.voice_client and ctx.voice_client.is_paused():
        ctx.voice_client.resume()
        await ctx.send("▶️ Resumed.")


@bot.command()
async def skip(ctx):
    track = current_tracks.get(ctx.guild.id) if ctx.guild else None
    if track and not track.done():
        track.cancel()
        await ctx.send("⏭️ Skipped.")


@bot.command()
async def queue(ctx):
    """Show upcoming tracks in playback order."""
    q = get_queue(ctx.guild.id)
    if not q:
        return await ctx.send("Queue is empty.")
    msg = "**Queue:**\n" + "\n".join(f"{i}. {item.title}" for i, item in enumerate(q, 1))
    await ctx.send(msg)


@bot.command()
async def cookies(ctx):
    """Check for the YouTube cookie file and show how to refresh it."""
    status = "✅ found" if COOKIE_FILE.exists() else "❌ missing"
    await ctx.send(f"`cookies.txt` is {status}.\n" + COOKIE_HELP)


@bot.event
async def on_ready():
    music_log.info("Bot is online as %s. Audio uses buffered 20 ms Opus frames.", bot.user)


def load_discord_token():
    path = BASE_DIR / "discord-credentials.json"
    try:
        credentials = json.loads(path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        raise SystemExit(f"Missing Discord credential file: {path}") from None
    except (UnicodeError, json.JSONDecodeError):
        raise SystemExit(f"Invalid JSON in {path.name}.") from None

    token = credentials.get("discord_token") if isinstance(credentials, dict) else None
    if not isinstance(token, str) or not token.strip():
        raise SystemExit(f"Set discord_token to a non-empty string in {path.name}.")
    return token.strip()


bot.run(load_discord_token())
