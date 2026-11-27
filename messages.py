"""Discord replies and formatting. Edit STATUS_LABELS to change playback wording."""

from enum import Enum, auto
from math import ceil

from discord.utils import escape_markdown


# Commands and help
PLAY_USAGE = "<song name or URL> [--from timestamp]"
SEEK_USAGE = "<timestamp>"
MUSIC_CHANNEL_USAGE = "[on|off]"
HELP_DESCRIPTIONS = {
    "play": "Search YouTube or queue a track by link.",
    "seek": "Jump to MM:SS or H:MM:SS in the current track.",
    "queue": "Show the current song, repeat, shuffle, and upcoming tracks.",
    "musicchannel": "Set this channel as the music channel or turn cleanup off.",
    "repeat": "Toggle repeat for the current song.",
    "shuffle": "Toggle shuffle for upcoming tracks.",
    "skip": "",
    "stop": "",
    "pause": "",
    "resume": "",
    "cookies": "Check for the YouTube cookie file and show how to refresh it.",
    "help": "List commands or show how to use one.",
}
HELP_BOTTOM_ORDER = ("skip", "stop", "pause", "resume", "cookies", "help")
PLAY_HINT = f"Use !play {PLAY_USAGE}."
SEEK_HINT = "Use !seek MM:SS or H:MM:SS."
TIMESTAMP_HINT = "Use MM:SS or H:MM:SS."

# Voice, queue, and search
JOIN_VOICE_FIRST = "Join a voice channel first."
VOICE_CONNECT_FAILED = "Could not join voice."
NO_TRACK_PLAYING = "No track playing."
TRACK_LOADING = "Track is loading."
CONNECTING_VOICE = "Connecting to voice"
FINDING_STREAM = "Looking up the audio stream"
BUFFERING_AUDIO = "Buffering audio"
WAITING_FOR_STREAM = "Waiting for the audio stream to become available"
REFRESHING_STREAM = "Refreshing the audio stream"
OPENING_REPLAY = "Opening cached audio"
STOPPED = "Stopped."
QUEUE_EMPTY = "Queue is empty."
UP_NEXT = "Up next"
NO_RESULTS = "No results found."
SELECTION_EXPIRED = "Selection expired."
SEARCH_FAILED = "Search failed."
AUDIO_LOAD_FAILED = "Could not load audio."
LIVE_SEEK_UNAVAILABLE = "Seeking is unavailable for live streams."
LIVE_REPEAT_UNAVAILABLE = "Repeat unavailable for live streams."
PREVIOUS_PAGE = "Previous"
NEXT_PAGE = "Next"
MUSIC_CHANNEL_HINT = "Use !musicchannel on or !musicchannel off."
MUSIC_CHANNEL_PERMISSION = "Allow Manage Messages for the bot in this channel, then try again."
MUSIC_CHANNEL_ADMIN = "Manage Channels permission is required."
MUSIC_CHANNEL_SERVER = "Use this command in a server channel."
MUSIC_CHANNEL_FAILED = "Could not set up the music channel."
MUSIC_CHANNEL_ON = "Music channel set."
MUSIC_CHANNEL_OFF = "Music channel cleanup off."
MUSIC_CHANNEL_INACTIVE = "Cleanup is already off in this channel."


def status_location(channel_id: int) -> str:
    return f"Music status is in <#{channel_id}>."


# YouTube cookies
REFRESH_COOKIES = "Refresh YouTube cookies. See !cookies."
COOKIE_HELP = (
    "1. Sign in to YouTube in a private window.\n"
    "2. Open <https://www.youtube.com/robots.txt> in the same tab.\n"
    "3. Export youtube.com cookies with Get cookies.txt LOCALLY, then close the window.\n"
    "4. Replace cookies.txt in the bot folder and retry !play."
)


def cookies_message(found: bool) -> str:
    status = "found" if found else "missing"
    return f"cookies.txt {status}.\n{COOKIE_HELP}"


def help_entry(usage: str, description: str) -> str:
    line = f"`{usage}`"
    return f"{line} — {description}" if description else line


def selection_prompt(count: int) -> str:
    choices = f"1–{count}" if count > 1 else "1"
    return f"Reply {choices} within 60 seconds."


def numbered_entry(number: int | str, title: str) -> str:
    return f"{number}. {title}"


def format_timestamp(seconds: float) -> str:
    minutes, seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}:{minutes:02d}:{seconds:02d}"
    return f"{minutes}:{seconds:02d}"


def track_ends_at(duration: float) -> str:
    return f"Track ends at {format_timestamp(duration)}."


def repeat_setting(enabled: bool) -> str:
    return "Repeat on" if enabled else "Repeat off"


def shuffle_setting(enabled: bool) -> str:
    return "Shuffle on" if enabled else "Shuffle off"


def queue_settings(repeat: bool, shuffle: bool) -> str:
    return f"*{repeat_setting(repeat)} · {shuffle_setting(shuffle)}*"


def queue_title(title: str) -> str:
    title = " ".join(title.split())
    return title if len(title) <= 256 else title[:255] + "…"


def playback_progress(position: float, duration: float | None, is_live: bool) -> str:
    total = "LIVE" if is_live else "--:--"
    if duration is not None and not is_live:
        total = format_timestamp(duration)
    return f"{format_timestamp(position)} / {total}"


class PlaybackState(Enum):
    QUEUED = auto()
    LOADING = auto()
    SEEKING = auto()
    PLAYING = auto()
    PAUSED = auto()
    REPLAYING = auto()
    FINISHED = auto()
    SKIPPED = auto()
    STOPPED = auto()
    INTERRUPTED = auto()


STATUS_LABELS = {
    PlaybackState.QUEUED: "Queued",
    PlaybackState.LOADING: "Processing",
    PlaybackState.SEEKING: "Seeking",
    PlaybackState.PLAYING: "Now Playing",
    PlaybackState.PAUSED: "Paused",
    PlaybackState.REPLAYING: "Replaying in 3s",
    PlaybackState.FINISHED: "Finished",
    PlaybackState.SKIPPED: "Skipped",
    PlaybackState.STOPPED: "Stopped",
    PlaybackState.INTERRUPTED: "Interrupted",
}


def queued_message(title: str) -> str:
    return f'{STATUS_LABELS[PlaybackState.QUEUED]} "{title[:1850]}"'


def status_message(state: PlaybackState, title: str, url: str, position: float,
                   duration: float | None, is_live: bool, detail: str | None = None,
                   *, repeat: bool | None = None, processing_stage: str | None = None,
                   processed_seconds: float | None = None) -> str:
    heading = STATUS_LABELS[state]
    if state in (PlaybackState.LOADING, PlaybackState.SEEKING) and processing_stage:
        heading += f" - {processing_stage}"
    elif state in (PlaybackState.PLAYING, PlaybackState.PAUSED) and processed_seconds is not None:
        heading += f" - Processed in {processed_seconds:.2f} secs"
    lines = []
    if state in (PlaybackState.PLAYING, PlaybackState.PAUSED, PlaybackState.SEEKING,
                 PlaybackState.REPLAYING, PlaybackState.FINISHED, PlaybackState.INTERRUPTED):
        if state is PlaybackState.FINISHED and duration is not None:
            position = duration
        lines.append(playback_progress(position, duration, is_live))
    if repeat is not None:
        lines.append(repeat_setting(repeat))
    if detail:
        lines.append(detail)
    if state is PlaybackState.INTERRUPTED:
        command = f"!play {url}"
        if not is_live:
            # A resume point must be strictly before EOF, even if duration was rounded.
            resume_at = min(position, ceil(duration) - 1) if duration is not None else position
            command += f" --from {format_timestamp(resume_at)}"
        lines.append(command)

    suffix = "".join(f"\n{line}" for line in lines)
    display_title = escape_markdown(queue_title(title), ignore_links=False)
    title_line = f'\n**"{display_title}"**'
    if display_title and len(heading) + len(title_line) + len(suffix) <= 2000:
        heading += title_line
    return (heading + suffix)[:2000]
