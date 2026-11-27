"""Expose one resolved media stream to FFmpeg with seekable, bounded byte requests."""

import asyncio
from contextlib import asynccontextmanager
import logging
import re
from secrets import token_urlsafe

from aiohttp import web
import yt_dlp
from yt_dlp.networking import Request
from yt_dlp.networking.exceptions import HTTPError


def read_range(info, cookie_file, first, last):
    # Each executor call owns its connection. Cancellation never closes a response
    # another thread is reading, and a blocked read has a finite timeout.
    with yt_dlp.YoutubeDL({"quiet": True, "socket_timeout": 12}, auto_init=False) as ydl:
        if cookie_file is not None and cookie_file.is_file():
            ydl.cookiejar.load(str(cookie_file))
        headers = ydl._calc_headers(dict(info), load_cookies=True)
        headers.update({"Range": f"bytes={first}-{last}", "Accept-Encoding": "identity"})
        try:
            upstream = ydl.urlopen(Request(info["url"], headers=headers))
        except HTTPError as error:
            error.close()
            raise
        with upstream:
            match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", upstream.headers.get("Content-Range", ""))
            if upstream.status != 206 or not match:
                raise ValueError("Media server did not honor byte ranges.")
            start, end, size = map(int, match.groups())
            if start != first or not start <= end <= last or end >= size:
                raise ValueError("Unexpected media range.")
            length = end - start + 1
            data = bytearray()
            while len(data) < length:
                part = upstream.read(length - len(data))
                if not part:
                    raise OSError("Incomplete media range.")
                data.extend(part)
            return size, data


@asynccontextmanager
async def seekable_media_url(info, cookie_file):
    # FFmpeg can now read container headers/indexes and seek to another byte offset.
    # Limit each fetch so a demuxer probe doesn't download an entire large chunk.
    chunk = min(info["downloader_options"]["http_chunk_size"], 512 * 1024)

    async def serve(request):
        requested_range = request.headers.get("Range")
        first, last = 0, None
        if requested_range is not None:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", requested_range)
            if not match:
                raise web.HTTPRequestRangeNotSatisfiable()
            first = int(match[1])
            last = int(match[2]) if match[2] else None
            if last is not None and last < first:
                raise web.HTTPRequestRangeNotSatisfiable()

        offset = first
        response = None
        while last is None or offset <= last:
            # FFmpeg often leaves the connection as soon as it can read a header or index.
            length = min(chunk, 16 * 1024) if response is None else chunk
            end = offset if request.method == "HEAD" else offset + length - 1
            if last is not None:
                end = min(last, end)
            try:
                size, data = await asyncio.to_thread(read_range, info, cookie_file, offset, end)
            except Exception as error:
                if response is None and isinstance(error, HTTPError) and error.status == 416:
                    raise web.HTTPRequestRangeNotSatisfiable() from None
                # Never log upstream signed URLs or headers.
                logging.getLogger("discord.music").warning("Seek range failed at byte %d (%s)",
                                                           offset, type(error).__name__)
                if response is None:
                    raise web.HTTPBadGateway() from None
                if request.transport is not None:
                    request.transport.close()
                return response

            if response is None:
                last = min(last, size - 1) if last is not None else size - 1
                headers = {"Accept-Ranges": "bytes", "Content-Length": str(last - first + 1)}
                if requested_range is not None:
                    headers["Content-Range"] = f"bytes {first}-{last}/{size}"
                response = web.StreamResponse(status=206 if requested_range is not None else 200, headers=headers)
                await response.prepare(request)
                if request.method == "HEAD":
                    return response
            await response.write(data)
            offset += len(data)
        return response

    app = web.Application()
    path = "/" + token_urlsafe(24)
    app.router.add_get(path, serve)
    runner = web.AppRunner(app, access_log=None, handler_cancellation=True, shutdown_timeout=1)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        port = runner.addresses[0][1]
        yield f"http://127.0.0.1:{port}{path}"
    finally:
        await runner.cleanup()
