import asyncio, socket, datetime, os, codecs
import io


class Done(Exception):
    pass

class ConnError(Exception):
    pass

Lock = asyncio.Lock()

greeting = """\
Baobab.
    0) Server mode
    1) Client mode

Write !help for help
"""

user_help = """\
When you in the connecting mode:
    !exit - stop the script
When you connected:
    !write_to - create a file in which received data will be written
    !read_from - send data from the file
    !stop - close the connection
    
    https://github.com/daniilaev/baobab
"""

async def main():
    print(greeting)
    while True:
        output_file_queue = asyncio.Queue()
        input_queue = asyncio.Queue()
        listener_safe_queue = asyncio.Queue()
        sender_safe_queue = asyncio.Queue()

        mode = first_user_input_manager()

        match mode:

            case 0:
                sock_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock_cli.bind(('0.0.0.0', 43567))
                ip = get_ip()

                try:
                    sock_cli.connect((ip, 43568))
                    conn = sock_cli

                except socket.error:

                    print("Unable to connect to server")
                    continue

            case 1:
                sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock_ser.bind(('0.0.0.0', 43568))
                sock_ser.listen(1)
                print("Listening...")
                conn, addr = sock_ser.accept()
                print("Connected to", addr)

            case 2:
                print("Script is stopped")
                return
            case 3:
                print(user_help)
        try:

            async with asyncio.TaskGroup() as group:

                group.create_task(listener(conn, output_file_queue, listener_safe_queue, Lock ))
                group.create_task(sender(conn, input_queue, sender_safe_queue, Lock ))
                group.create_task(second_user_input_manager(input_queue, output_file_queue))

        except* Done:
            print("Done")

        except* ConnError:
            print("Connection aborted")

        except* socket.error:
            print("Connection aborted")

        finally:
            conn.close()
            await cleanup(output_file_queue, input_queue, listener_safe_queue, sender_safe_queue)



async def listener(sock: socket.socket, output_file_queue: asyncio.Queue, safe_queue: asyncio.Queue, lock: asyncio.Lock):
    dec = codecs.getincrementaldecoder("unicode_escape")("replace")
    while True:
        working_file = None

        prefix = await asyncio.to_thread(sock.recv, 8)

        if len(prefix) != 8:
            raise ConnError

        size = int.from_bytes(prefix, "little", signed=False)
        current_length = 0
        remains = size

        if output_file_queue.qsize() > 0:

            async with lock:
                working_file = await output_file_queue.get()
                safe_queue.put_nowait(working_file)

            while current_length != size:

                if remains < 65535:
                    data = sock.recv(remains)
                else:
                    data = sock.recv(65535)

                length = len(data)
                remains -= length

                if length == 0:
                    raise ConnError

                working_file.write(data)
                current_length += length

            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] {size} bytes received and wrote successfully")

            async with lock:
                await safe_queue.get()
                working_file.close()

        else:

            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Msg: ", end='')

            while current_length != size:

                if remains < 65535:
                    data = sock.recv(remains)
                else:
                    data = sock.recv(65535)

                length = len(data)

                if length == 0:
                    raise ConnError

                remains -= length
                current_length += length

                print(dec.decode(data), end='')

            try:
                dec.decode(b'', final=True)
                print()
            except UnicodeDecodeError:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Error occurred while decoding ")
        dec.reset()

async def sender(sock: socket.socket, input_queue: asyncio.Queue, safe_queue: asyncio.Queue, lock: asyncio.Lock):

    while True:

        raw_input = await input_queue.get()
        input_type = type(raw_input)
        if input_type == io.BufferedReader:
            async with lock:
                working_file = raw_input
                safe_queue.put_nowait(working_file)
            pos = working_file.tell()
            working_file.seek(0, os.SEEK_END)
            size = working_file.tell()
            working_file.seek(pos)

            try:
                prefix = size.to_bytes(8, "little", signed=False)
            except OverflowError:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Error: Can't send more than 16 exabytes.")
                continue

            sock.sendall(prefix)
            for i in range(0, size, 65535):
                data = raw_input.read(65535)
                sock.sendall(data)
            async with lock:
                (await safe_queue.get()).close()
                working_file = None

            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] {size} bytes sent successfully")

        elif input_type == str:
            data = raw_input.encode("unicode_escape")
            length = len(data)
            prefix = length.to_bytes(8, "little", signed=False)
            sock.sendall(prefix)
            for i in range(0, length, 65535):
                sock.sendall(data[i:i + 65535])



async def second_user_input_manager(input_queue: asyncio.Queue, output_file_queue: asyncio.Queue): ###

    while True:
        raw_input = await asyncio.to_thread(input, "$ ")

        if raw_input[0] == '!':

            lexemes = raw_input[1:].split()

            if len(lexemes) == 0:
                print("Invalid input")
                continue

            match lexemes[0]:

                case "read_from":

                    try:

                        assert len(lexemes) == 2
                        input_file = open(lexemes[1], "rb")
                        await input_queue.put(input_file)

                    except AssertionError:

                        print("Invalid input")

                    except FileNotFoundError:

                        print("File not found")

                case "write_to":

                    try:
                        assert len(lexemes) == 2
                        output_file = open(lexemes[1], "wb")
                        await output_file_queue.put(output_file)

                    except AssertionError:

                        print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")

                    except FileNotFoundError:

                        print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] File not found")

                #case "append to":

                case "stop":

                    raise Done

                case "help":
                    print(user_help)

                case _:

                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")

            continue

        input_queue.put_nowait(raw_input)



def first_user_input_manager() -> int: ###
    while True:

        try:
            raw_mode = input("Enter the mode: ")

            if raw_mode == "!exit":
                return 2

            mode = int(raw_mode)

        except ValueError:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid mode")
            continue

        if mode != 0 and mode != 1 and mode != 2:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid mode")
            continue

        break

    return mode



def get_ip() -> str: ###
    while True:

        ip = input("Enter the ip: ")

        if ip == "localhost":
            return "localhost"

        valid = 0

        for byte in ip.split('.'):

            try:

                if 0 <= int(byte) <= 255:

                    valid += 1

            except ValueError:

                pass

        if valid != 4:

            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid ip")
            break

        return ip



async def cleanup(*args):
    for queue in args:
        while queue.qsize() > 0:
            value = await queue.get()
            value_type = type(value)
            if value_type == io.BufferedReader or value_type == io.BufferedWriter:
                value.close()


asyncio.run(main())