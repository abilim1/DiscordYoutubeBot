import asyncio
import json
import logging
import re
from itertools import chain
from pathlib import Path
from time import perf_counter

import discord
from discord.ext import commands

import messages
import playback
from music_cleanup import MusicContext, begin_music_command, cleanup
from status_panel import panels


class MusicBot(commands.Bot):
    async def get_context(self, origin, /, *, cls=MusicContext):
        return await super().get_context(origin, cls=cls)


class MusicHelpCommand(commands.DefaultHelpCommand):
    def get_destination(self):
        if self.context.guild and cleanup.enabled(self.context.guild.id, self.context.channel.id):
            return self.context
        return super().get_destination()

    async def send_bot_help(self, mapping):
        entries = {}
        for command in await self.filter_commands(chain.from_iterable(mapping.values()), sort=True):
            names = " / ".join(f"{self.context.clean_prefix}{name}" for name in (command.name, *command.aliases))
            usage = f"{names} {command.signature}".rstrip()
            entries[command.name] = messages.help_entry(usage, command.short_doc)

        bottom = [entries.pop(name) for name in messages.HELP_BOTTOM_ORDER if name in entries]
        sections = ["\n".join(entries.values()), "\n".join(bottom)]
        await self.get_destination().send("\n\n".join(filter(None, sections)))


intents = discord.Intents.default()
intents.message_content = True
bot = MusicBot(command_prefix="!", intents=intents, help_command=MusicHelpCommand(
    command_attrs={"help": messages.HELP_DESCRIPTIONS["help"]},
))
bot.before_invoke(begin_music_command)

music_log = logging.getLogger("discord.music")
pending_choices = {}
status_channels = {}
last_results = {}
last_interruptions = {}


def parse_timestamp(value: str) -> int:
    value = value.strip()
    if not re.fullmatch(r"[0-9]+:(?:[0-5][0-9]:)?[0-5][0-9]", value):
        raise ValueError(messages.TIMESTAMP_HINT)
    seconds = 0
    for part in value.split(":"):
        seconds = seconds * 60 + int(part)
    return seconds


def parse_play_query(query: str) -> tuple[str, int]:
    parts = re.split(r"(?<!\S)--from(?=\s|$)", query.strip(), maxsplit=1)
    query = parts[0].strip()
    if query.startswith("<") and query.endswith(">"):
        query = query[1:-1].strip()
    if not query:
        raise ValueError(messages.PLAY_HINT)
    start_at = parse_timestamp(parts[1]) if len(parts) == 2 else 0
    if re.match(r"^(?:(?:www|m|music)\.)?(?:youtube\.com|youtu\.be)/", query, re.I):
        query = "https://" + query
    return query, start_at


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
            await cleanup.remove_selection(message)


async def select_track(ctx, query, key):
    choices = {}
    reply = asyncio.get_running_loop().create_future()
    pending_choices[key] = (reply, choices)
    prompt_message = None
    try:
        async with ctx.typing():
            tracks = await asyncio.to_thread(playback.search_tracks, query)
        if reply.cancelled():
            return
        if not tracks:
            await ctx.send(messages.NO_RESULTS)
            return
        cards = []
        for number, (video_id, title) in enumerate(tracks, 1):
            url = f"https://www.youtube.com/watch?v={video_id}"
            choices[str(number)] = (url, title)
            card = discord.Embed(title=messages.numbered_entry(number, title[:200]), url=url)
            card.set_thumbnail(url=f"https://i.ytimg.com/vi/{video_id}/default.jpg")
            cards.append(card)

        prompt = messages.selection_prompt(len(choices))
        if ctx.bot_permissions.embed_links:
            prompt_message = await ctx.channel.send(prompt, embeds=cards, allowed_mentions=discord.AllowedMentions.none())
        else:
            lines = [messages.numbered_entry(i, discord.utils.escape_markdown(title[:160]))
                     for i, (_, title) in choices.items()]
            prompt_message = await ctx.channel.send("\n".join([prompt, *lines]), allowed_mentions=discord.AllowedMentions.none())
        return await asyncio.wait_for(reply, timeout=60)
    except asyncio.TimeoutError:
        await ctx.send(messages.SELECTION_EXPIRED)
    except asyncio.CancelledError:
        if not reply.cancelled():
            raise
    finally:
        if key in pending_choices and pending_choices[key][0] is reply:
            del pending_choices[key]
        if prompt_message is not None and cleanup.enabled(ctx.guild.id, ctx.channel.id):
            try:
                await prompt_message.delete()
            except discord.HTTPException:
                pass


@bot.command(usage=messages.PLAY_USAGE, help=messages.HELP_DESCRIPTIONS["play"])
async def play(ctx, *, query: str = ""):
    if not ctx.guild or not ctx.author.voice:
        return await ctx.send(messages.JOIN_VOICE_FIRST)
    try:
        query, start_at = parse_play_query(query)
    except ValueError as error:
        return await ctx.send(str(error))
    key = (ctx.guild.id, ctx.channel.id, ctx.author.id)
    previous = pending_choices.pop(key, None)
    if previous:
        previous[0].cancel()

    if query.lower().startswith(("https://", "http://")):
        track = (query, query)
    else:
        try:
            track = await select_track(ctx, query, key)
        except Exception as error:
            music_log.warning("Search failed (%s)", type(error).__name__)
            return await ctx.send(playback.playback_error(error, messages.SEARCH_FAILED))
        if not track:
            return

    selected_at = perf_counter()
    url, title = track
    remember_channel(ctx)

    async def on_status(request, content):
        if request.status_error and not request.was_current:
            designated = cleanup.channel_for(ctx.guild.id)
            if playback.current_tracks.get(ctx.guild.id) is None:
                last_results[ctx.guild.id] = content
            if ctx.guild.id in playback.current_tracks or (designated and designated != ctx.channel.id):
                await ctx.send(content)
        elif (not request.was_current and request.playback_state is messages.PlaybackState.LOADING and
              ctx.guild.id not in playback.current_tracks):
            last_results[ctx.guild.id] = content
        elif playback.current_tracks.get(ctx.guild.id) is request:
            if request.playback_state is messages.PlaybackState.INTERRUPTED:
                last_interruptions[ctx.guild.id] = (request.url, content)
            elif (request.playback_state is messages.PlaybackState.PLAYING and
                  last_interruptions.get(ctx.guild.id, (None,))[0] == request.url):
                last_interruptions.pop(ctx.guild.id)
            if request.status_error or request.playback_state in TERMINAL_STATES:
                last_results[ctx.guild.id] = content
            else:
                last_results.pop(ctx.guild.id, None)
        await refresh_status(ctx.guild)

    request = playback.TrackRequest(url, title, ctx.message, selected_at, start_at=start_at, status_callback=on_status)
    await playback.enqueue(ctx, request)


@bot.command(usage=messages.SEEK_USAGE, help=messages.HELP_DESCRIPTIONS["seek"])
async def seek(ctx, *, timestamp: str = ""):
    try:
        seconds = parse_timestamp(timestamp)
    except ValueError:
        return await ctx.send(messages.SEEK_HINT)
    await playback.seek_current(ctx, seconds)


@bot.command(help=messages.HELP_DESCRIPTIONS["stop"])
@commands.guild_only()
async def stop(ctx):
    for key in list(pending_choices):
        if key[0] == ctx.guild.id:
            pending_choices.pop(key)[0].cancel()
    interrupted = last_interruptions.pop(ctx.guild.id, None)
    if interrupted and last_results.get(ctx.guild.id) == interrupted[1]:
        last_results.pop(ctx.guild.id)
    await playback.stop_current(ctx, announce=not cleanup.enabled(ctx.guild.id, ctx.channel.id))
    await refresh_status(ctx.guild)


@bot.command(help=messages.HELP_DESCRIPTIONS["pause"])
async def pause(ctx):
    await playback.pause_current(ctx)


@bot.command(help=messages.HELP_DESCRIPTIONS["resume"])
async def resume(ctx):
    await playback.resume_current(ctx)


@bot.command(help=messages.HELP_DESCRIPTIONS["skip"])
async def skip(ctx):
    await playback.skip_current(ctx)


@bot.command(aliases=["replay"], help=messages.HELP_DESCRIPTIONS["repeat"])
async def repeat(ctx):
    await playback.toggle_repeat(ctx)


@bot.command(help=messages.HELP_DESCRIPTIONS["shuffle"])
@commands.guild_only()
async def shuffle(ctx):
    await playback.toggle_shuffle(ctx, announce=not cleanup.enabled(ctx.guild.id, ctx.channel.id))
    await refresh_status(ctx.guild)


TERMINAL_STATES = {messages.PlaybackState.FINISHED, messages.PlaybackState.SKIPPED,
                   messages.PlaybackState.INTERRUPTED, messages.PlaybackState.STOPPED}


def status_pages(guild_id):
    current = playback.current_tracks.get(guild_id)
    queued = playback.queues.get(guild_id, ())
    listing = commands.Paginator(prefix=None, suffix=None)
    active = current is not None and not current.status_error and current.playback_state not in TERMINAL_STATES
    result = None
    if active:
        state = current.playback_state
        position = current.position
        if state is messages.PlaybackState.SEEKING:
            position = current.next_seek if current.next_seek is not None else current.start_at
        add_status_text(listing, messages.status_message(
            state, current.title, current.url, position, current.duration, current.is_live,
            processing_stage=current.processing_stage, processed_seconds=current.processed_seconds,
        ))
    else:
        result = last_results.get(guild_id, messages.NO_TRACK_PLAYING)
        add_status_text(listing, result)
    listing.add_line(messages.queue_settings(bool(active and current.repeat_enabled), playback.shuffle_enabled(guild_id)))
    if queued:
        listing.add_line()
        listing.add_line(messages.UP_NEXT)
        for number, item in enumerate(queued, 1):
            listing.add_line(messages.numbered_entry(number, messages.queue_title(item.title)))
    else:
        listing.add_line(f"*{messages.QUEUE_EMPTY}*")
    interrupted = last_interruptions.get(guild_id)
    if interrupted and interrupted[1] != result:
        listing.add_line()
        add_status_text(listing, interrupted[1])
    return listing.pages


def add_status_text(listing, content):
    for line in content.splitlines():
        for offset in range(0, len(line), 1998):
            listing.add_line(line[offset:offset + 1998])


def remember_channel(ctx):
    if not cleanup.channel_for(ctx.guild.id):
        status_channels.setdefault(ctx.guild.id, {})[ctx.channel.id] = ctx.channel


async def refresh_status(guild):
    designated = cleanup.channel_for(guild.id)
    if designated:
        channel = guild.get_channel_or_thread(designated)
        channels = (channel,) if channel else ()
    else:
        channels = tuple(status_channels.get(guild.id, {}).values())
    if channels:
        await asyncio.gather(*(panels.show(channel, lambda: status_pages(guild.id)) for channel in channels))


@bot.command(aliases=["status"], help=messages.HELP_DESCRIPTIONS["queue"])
async def queue(ctx):
    if not ctx.guild:
        return await ctx.send(messages.QUEUE_EMPTY)
    designated = cleanup.channel_for(ctx.guild.id)
    if designated and designated != ctx.channel.id:
        await refresh_status(ctx.guild)
        return await ctx.send(messages.status_location(designated))
    remember_channel(ctx)
    await panels.show(ctx.channel, lambda: status_pages(ctx.guild.id), page=0)


@bot.command(usage=messages.MUSIC_CHANNEL_USAGE, help=messages.HELP_DESCRIPTIONS["musicchannel"])
@commands.guild_only()
@commands.has_permissions(manage_channels=True)
async def musicchannel(ctx, mode: str = "on"):
    mode = mode.lower()
    if mode == "off":
        if cleanup.disable(ctx.guild.id, ctx.channel.id):
            return await ctx.send(messages.MUSIC_CHANNEL_OFF)
        return await ctx.send(messages.MUSIC_CHANNEL_INACTIVE)
    if mode != "on":
        return await ctx.send(messages.MUSIC_CHANNEL_HINT)
    if not ctx.bot_permissions.manage_messages:
        return await ctx.send(messages.MUSIC_CHANNEL_PERMISSION)
    panel = await panels.show(ctx.channel, lambda: status_pages(ctx.guild.id), page=0)
    if panel is None or not cleanup.configure(ctx.guild.id, ctx.channel.id):
        return await ctx.send(messages.MUSIC_CHANNEL_FAILED)
    status_channels.pop(ctx.guild.id, None)
    await begin_music_command(ctx)
    await ctx.send(messages.MUSIC_CHANNEL_ON)


@musicchannel.error
async def musicchannel_error(ctx, error):
    if isinstance(error, commands.MissingPermissions):
        await ctx.send(messages.MUSIC_CHANNEL_ADMIN)
    elif isinstance(error, commands.NoPrivateMessage):
        await ctx.send(messages.MUSIC_CHANNEL_SERVER)
    else:
        raise error


@bot.event
async def on_raw_message_delete(payload):
    panels.deleted(payload.channel_id, payload.message_id)


@bot.event
async def on_raw_bulk_message_delete(payload):
    for message_id in payload.message_ids:
        panels.deleted(payload.channel_id, message_id)


@bot.command(help=messages.HELP_DESCRIPTIONS["cookies"])
async def cookies(ctx):
    await ctx.send(messages.cookies_message(playback.COOKIE_FILE.is_file()))


@bot.event
async def on_voice_state_update(member, before, after):
    if before.channel == after.channel:
        return
    guild = member.guild
    vc = guild.voice_client
    if member.id == bot.user.id:
        if after.channel is None or vc is None:
            playback.cancel_idle_timer(guild.id)
            await refresh_status(guild)
        else:
            playback.refresh_idle_timer(vc, after.channel)
    elif vc is not None and not member.bot and vc.channel in (before.channel, after.channel):
        if after.channel == vc.channel:
            # Even a brief visit starts a new minute if the listener has already left again.
            playback.cancel_idle_timer(guild.id)
        playback.refresh_idle_timer(vc)


@bot.event
async def on_ready():
    for vc in bot.voice_clients:
        playback.refresh_idle_timer(vc)
    for guild in bot.guilds:
        if cleanup.channel_for(guild.id):
            await refresh_status(guild)
    music_log.info("Bot is online as %s. Audio uses buffered 20 ms Opus frames.", bot.user)


def load_discord_token():
    path = Path(__file__).resolve().with_name("discord-credentials.json")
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


if __name__ == "__main__":
    bot.run(load_discord_token())
