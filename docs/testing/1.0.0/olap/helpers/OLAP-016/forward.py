"""Runs in each machine's container. A server without a certificate answers only its own machine, so clients
outside come through this: port 9000 of the container to port 8000 on its loopback."""
import asyncio


async def pipe(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()


async def one(reader, writer):
    try:
        up_reader, up_writer = await asyncio.open_connection('127.0.0.1', 8000)
    except OSError:
        writer.close()
        return
    await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))


async def main():
    async with await asyncio.start_server(one, '0.0.0.0', 9000) as server:
        await server.serve_forever()


asyncio.run(main())
