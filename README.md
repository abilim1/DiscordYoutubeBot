# Discord music bot

Play music from YouTube in a Discord voice channel. Join voice and type `!play Daft Punk One More Time` in text chat. The bot shows up to five matches. Reply with a number within 60 seconds, and it joins your channel to play your pick. If you already have a YouTube link, paste it after `!play` to skip the search.

Each Discord server has its own queue. Selecting a song or starting playback updates an editable status message. `!queue` and `!status` show its first page with the current song, playback position, repeat and shuffle settings, and upcoming songs in playback order. Long queues have Previous and Next buttons. Use `!shuffle` to mix the upcoming songs. New requests join at random positions while shuffle is on. Turning it off restores the remaining songs to request order. Use `!skip` to advance, `!pause` and `!resume` during playback, or `!stop` to clear the queue and disconnect.

`!repeat` and `!replay` toggle repeat for the current song. When it ends, the bot waits three seconds and starts again from the beginning. The first replay streams the song and saves the audio to a temporary file. Later replays use the complete local copy. Ordinary playback creates no replay file. The cache is limited to 64 MiB per active track. Larger tracks can still repeat by streaming again. Disabling repeat during a song lets that pass finish. Disabling it during the gap advances the queue immediately. Live streams do not support repeat.

The bot stays in voice for 60 seconds after the last human leaves. If someone returns during that minute, playback and the queue continue as before. If the channel stays empty of people, the bot stops playback, clears that server's queue, and disconnects. Other bots can stay in the channel without extending the timer.

The status panel shows the current processing step while a track loads. When audio reaches the Discord voice player, `Now Playing` shows the startup time in seconds. Waiting in the queue and the three-second repeat delay are excluded. The playback position updates every five seconds. Use `!seek 12:34` to jump within the current track, or `!play <song name or URL> --from 1:02:30` to queue a track at a specific position. If playback is interrupted, the message includes a command to continue from the last tracked position. Live streams display `LIVE` and do not support seeking.

## Set up a music text channel

1. In the chosen text channel's permissions, allow the bot to **View Channel**, **Send Messages**, and **Manage Messages**.
2. From an account with **Manage Channels** in that channel, send `!musicchannel on`. The bot creates or reuses its status message there. Subsequent music commands appear below it.
3. Use `!play` as usual. Each recognized command replaces the previous tracked user command in that channel. After a search, the bot removes the search results and the accepted number. Help and error replies expire after 30 seconds or when the next command arrives. Ordinary conversation and messages from before setup stay in place.

Run `!musicchannel off` in the designated channel to disable cleanup, or run `!musicchannel on` in a different text channel to move it there. The bot remembers the channel and status message across restarts in `music-panel.sqlite3` beside the Python files. If someone deletes the panel, its replacement appears at the current end of the chat.

## Editing the bot

Edit `messages.py` to change Discord replies. `STATUS_LABELS` controls wording such as "Now Playing" and "Finished". `status_message()` formats the title, processing time, playback position, and recovery command. `HELP_DESCRIPTIONS` and `HELP_BOTTOM_ORDER` control the help menu. Restart the bot to load your edits.

`discordbot.py` starts the bot and handles commands. `playback.py` manages queues, playback controls, buffering, and stream selection. `seek_stream.py` serves seekable byte ranges to FFmpeg. `replay_cache.py` stores and reads audio for local replay. `status_panel.py` maintains the editable status message and `music_cleanup.py` manages cleanup in the designated channel. Keep the Python modules together when deploying.

Run `python -m unittest discover -s tests -v` to check playback controls, queue order, replay caching, seek recovery, and the empty-channel timeout.

## Run your own bot

The bot runs on Python 3.11 or newer. Install FFmpeg for voice playback and make sure `ffmpeg` is on your PATH.

For full YouTube support, install Node.js 22 or newer and make sure `node --version` works in your terminal. This project configures yt-dlp to use Node.js when resolving YouTube streams that involve JavaScript challenges. You can start the bot and use Discord commands without Node.js, but some YouTube streams may be unavailable. [yt-dlp runtime requirements](https://github.com/yt-dlp/yt-dlp/wiki/EJS#node)

From the folder containing `discordbot.py`, install the Python dependencies:

```sh
python -m pip install -U "discord.py[voice]==2.7.1" "davey==0.1.6" "yt-dlp[default]"
```

`discord.py` 2.7.1 uses the voice encryption API from `davey` 0.1.6. Installing `davey` 0.2.0 alongside it can leave the bot showing a green speaking ring while listeners hear silence. Check the versions with `python -m discord --version` in the bot's environment and restart the bot after changing either package. [davey 0.2.0 release notes](https://github.com/Snazzah/davey/releases/tag/py-0.2.0)

## Discord token

Create `discord-credentials.json` beside `discordbot.py` and replace the placeholder with your bot token from the **Bot** tab in the [Discord Developer Portal](https://discord.com/developers/applications).

```json
{
  "discord_token": "YOUR_DISCORD_BOT_TOKEN"
}
```

Enable **Message Content Intent** in the same Bot tab so the bot can read `!` commands. Add the bot to your server with access to read and send messages in text chat and to connect and speak in voice. Restart the bot after changing its token.

## YouTube cookies (optional)

You can try a public video first. If YouTube asks you to sign in, export a session from an account that can play the video.

1. In Chrome, install **Get cookies.txt LOCALLY** using the link in the [yt-dlp cookie FAQ](https://github.com/yt-dlp/yt-dlp/wiki/FAQ#how-do-i-pass-cookies-to-yt-dlp). In Chrome’s extension details, enable **Allow in Incognito**.
2. Open a fresh Incognito window with a single tab. Go to YouTube and sign in to the account you want the bot to use.
3. In that **same tab**, open [youtube.com/robots.txt](https://www.youtube.com/robots.txt). A plain-text page is expected.
4. Open the extension and export **only the cookies for youtube.com** in **Netscape** text format. Close the Incognito window immediately after exporting. YouTube can rotate the cookies if you keep browsing in that session.
5. Save the exported file as `cookies.txt` beside `discordbot.py`. On Windows, enable file name extensions in File Explorer so you can check for an accidental name like `cookies.txt.txt`.

Keep both credential files private. The cookie file contains signed-in session data. The project’s `.gitignore` covers both filenames, but a ZIP of the whole folder can still include them.

## Start the bot and test playback

1. From the project folder, start the bot with `python discordbot.py`.
2. Join a voice channel and send `!play` followed by a YouTube link in text chat. Keep the Python process running while you listen.
3. If you configured cookies, send `!cookies` to check that the bot found the file. To test whether the session works, play a video that requires sign-in and that your account can access.

If YouTube asks you to sign in again or the bot reports expired cookies, repeat the export, replace `cookies.txt`, and retry `!play`. The bot reads the updated cookies on the next request, so you can leave it running. [yt-dlp’s YouTube cookie export guide](https://github.com/yt-dlp/yt-dlp/wiki/Extractors#exporting-youtube-cookies)
