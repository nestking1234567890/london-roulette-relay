import asyncio
import os
import random
import socket

ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
PORT = int(os.environ.get("RELAY_PORT", "22121"))

rooms = {}


def generate_code():
    for _ in range(200):
        code = "".join(random.choice(ALPHABET) for _ in range(5))
        if code not in rooms:
            return code
    return "LR" + str(random.randint(100, 999))


def set_nodelay(writer):
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


async def safe_send(writer, text):
    try:
        writer.write(text.encode("utf-8"))
        await writer.drain()
        return True
    except Exception:
        return False


def safe_close(writer):
    if writer is None:
        return
    try:
        writer.close()
    except Exception:
        pass


async def pipe_stream(reader, peer_writer):
    try:
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=45.0)
            if not line:
                break
            peer_writer.write(line)
            await peer_writer.drain()
    except Exception:
        pass


async def handle_client(reader, writer):
    set_nodelay(writer)
    code = None
    is_host = False

    try:
        raw = await asyncio.wait_for(reader.readline(), timeout=15.0)
        if not raw:
            safe_close(writer)
            return

        line = raw.decode("utf-8", errors="ignore").strip()
        parts = line.split("|", 1)
        cmd = parts[0]
        arg = parts[1].strip().upper() if len(parts) > 1 else ""

        if cmd == "RELAY_HOST":
            is_host = True
            code = generate_code()
            guest_event = asyncio.Event()
            done_event = asyncio.Event()
            room = {
                "host_reader": reader,
                "host_writer": writer,
                "guest_reader": None,
                "guest_writer": None,
                "paired": guest_event,
                "done": done_event,
            }
            rooms[code] = room

            if not await safe_send(writer, f"RELAY_CREATED|{code}\n"):
                rooms.pop(code, None)
                safe_close(writer)
                return

            while not guest_event.is_set():
                read_task = asyncio.create_task(reader.readline())
                wait_task = asyncio.create_task(guest_event.wait())
                done, pending = await asyncio.wait(
                    {read_task, wait_task},
                    timeout=900.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )

                for task in pending:
                    task.cancel()

                if not done:
                    rooms.pop(code, None)
                    safe_close(writer)
                    return

                if wait_task in done:
                    break

                host_line = read_task.result()
                if not host_line:
                    rooms.pop(code, None)
                    safe_close(writer)
                    return

                text = host_line.decode("utf-8", errors="ignore").strip()
                if text.startswith("PING|"):
                    if not await safe_send(writer, "PONG|1\n"):
                        rooms.pop(code, None)
                        safe_close(writer)
                        return

            guest_reader = room["guest_reader"]
            guest_writer = room["guest_writer"]
            if guest_reader is None or guest_writer is None:
                rooms.pop(code, None)
                safe_close(writer)
                return

            t1 = asyncio.create_task(pipe_stream(reader, guest_writer))
            t2 = asyncio.create_task(pipe_stream(guest_reader, writer))
            _, pending = await asyncio.wait(
                {t1, t2},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()

            rooms.pop(code, None)
            safe_close(guest_writer)
            safe_close(writer)
            done_event.set()
            return

        if cmd == "RELAY_JOIN":
            room = rooms.get(arg)
            if room is None:
                await safe_send(writer, "RELAY_ERR|Nie znaleziono pokoju o takim kodzie.\n")
                safe_close(writer)
                return

            if room["paired"].is_set():
                await safe_send(writer, "RELAY_ERR|Ten pokój jest już pełny.\n")
                safe_close(writer)
                return

            room["guest_reader"] = reader
            room["guest_writer"] = writer

            ok_host = await safe_send(room["host_writer"], "RELAY_READY|guest\n")
            ok_guest = await safe_send(writer, "RELAY_READY|host\n")
            if not ok_host or not ok_guest:
                rooms.pop(arg, None)
                safe_close(room["host_writer"])
                safe_close(writer)
                return

            room["paired"].set()
            await room["done"].wait()
            return

        await safe_send(writer, "RELAY_ERR|Nieznane polecenie.\n")
        safe_close(writer)
    except Exception:
        if is_host and code:
            room = rooms.pop(code, None)
            if room is not None:
                safe_close(room.get("guest_writer"))
                room["done"].set()
        safe_close(writer)


async def main():
    server = await asyncio.start_server(handle_client, "0.0.0.0", PORT)
    print(f"London Roulette Relay listening on 0.0.0.0:{PORT}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())