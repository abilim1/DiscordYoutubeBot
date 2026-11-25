# Discord music bot

Place the files below in the same folder as `discordbot.py`. The bot needs a Discord token to start. YouTube cookies are optional for public videos and useful when YouTube asks you to sign in.

## Discord token

Create `discord-credentials.json` beside `discordbot.py` and replace the placeholder with your bot token from the **Bot** tab in the [Discord Developer Portal](https://discord.com/developers/applications).

```json
{
  "discord_token": "YOUR_DISCORD_BOT_TOKEN"
}
```

Restart the bot after changing the token. For `!` commands to work, enable **Message Content Intent** in the same Bot tab.

## YouTube cookies

1. In Chrome, install **Get cookies.txt LOCALLY** using the link in the [yt-dlp cookie FAQ](https://github.com/yt-dlp/yt-dlp/wiki/FAQ#how-do-i-pass-cookies-to-yt-dlp). In Chrome’s extension details, enable **Allow in Incognito**.
2. Open a fresh Incognito window with a single tab. Go to YouTube and sign in to the account you want the bot to use.
3. In that **same tab**, open [youtube.com/robots.txt](https://www.youtube.com/robots.txt). A plain-text page is expected.
4. Open the extension and export **only the cookies for youtube.com** in **Netscape** text format. Close the Incognito window immediately after exporting. YouTube can rotate the cookies if you keep browsing in that session.
5. Save the exported file as `cookies.txt` beside `discordbot.py`. On Windows, enable file name extensions in File Explorer so you can check for an accidental name like `cookies.txt.txt`.

Keep both credential files private. The cookie file contains signed-in session data. The project’s `.gitignore` covers both filenames, but a ZIP of the whole folder can still include them.

## Cache folders

You can skip both cache folders when setting up or copying the bot. yt-dlp creates `yt-dlp-cache/` as needed to reuse YouTube extraction data between requests. The current bot does not use `cache/`. Git ignores both folders.

## Check the setup

1. From the project folder, start the bot with `python discordbot.py`.
2. In a Discord text channel, send `!cookies`. A **found** response confirms the file is in the expected location. This command checks file presence only.
3. Join a voice channel and send `!play` followed by a YouTube link. To test signed-in access specifically, choose a video that requires sign-in and that your YouTube account can play.

If YouTube asks you to sign in again or the bot reports expired cookies, repeat the export, replace `cookies.txt`, and retry `!play`. The bot reads the updated cookies on the next request, so you can leave it running. [yt-dlp’s YouTube cookie export guide](https://github.com/yt-dlp/yt-dlp/wiki/Extractors#exporting-youtube-cookies)
