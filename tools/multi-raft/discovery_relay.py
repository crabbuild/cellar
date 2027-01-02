# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Loopback TCP fault boundary for one provider's inbound Foca listener."""

import asyncio
from collections import Counter
import socket


class Relay:
    """Relay opaque TLS bytes. Never handle application or authority traffic."""

    def __init__(self):
        self.tasks = set()
        self.counts = Counter()
        self.mode = "normal"

    async def start(self):
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        public = self.server.sockets[0].getsockname()[1]
        with socket.socket() as private:
            private.bind(("127.0.0.1", 0))
            self.port = private.getsockname()[1]
        return f"{self.port},{public}"

    def accept(self, reader, writer):
        task = asyncio.create_task(self.handle(reader, writer))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def handle(self, reader, writer):
        upstream = None
        transfers = []
        try:
            if self.mode == "drop":
                self.counts["dropped"] += 1
                return
            incoming, upstream = await asyncio.open_connection("127.0.0.1", self.port)

            async def pump(source, target, inbound):
                while block := await source.read(65536):
                    if inbound:
                        if self.mode == "drop":
                            self.counts["dropped"] += 1
                            return
                        if self.mode == "delay":
                            await asyncio.sleep(.025)
                            self.counts["delayed"] += 1
                    target.write(block)
                    await target.drain()
                    if not inbound and self.mode == "heal":
                        self.counts["reply_bytes"] += len(block)

            transfers = [asyncio.create_task(pump(reader, upstream, True)),
                         asyncio.create_task(pump(incoming, writer, False))]
            await asyncio.wait(transfers, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            self.counts["connect_errors"] += 1
        finally:
            writer.close()
            if upstream:
                upstream.close()
            for task in transfers:
                task.cancel()
            await asyncio.gather(*transfers, return_exceptions=True)

    async def phase(self, mode, active):
        self.mode = mode
        if active:
            field = {"delay": "delayed", "drop": "dropped", "heal": "reply_bytes"}[mode]

            async def observe():
                while not self.counts[field]:
                    await asyncio.sleep(.02)
            await asyncio.wait_for(observe(), 15)

    async def close(self):
        self.server.close()
        await self.server.wait_closed()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
