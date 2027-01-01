import asyncio, socket, datetime, os, codecs
import io
from asyncio import CancelledError


class Done(Exception):
    pass

class ConnError(Exception):
    pass

Lock = asyncio.Lock()

greeting = """\
Baobab.
    0) Client mode
    1) Server mode

Write !help for help
"""

user_help = """\
When you choose the mode:
    !exit - stop the script
    !help - usage information
When you connected:
    !write_to - create a file in which received data will be written
    !read_from - send data from the file
    !exit - close the connection
When you choose the IP:
    !exit - stop the choosing
    !help - usage information

    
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
                ip = third_user_input_manager()
                if ip == 0:
                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Stopped")
                    continue

                try:
                    sock_cli.connect((ip, 43568))
                    conn = sock_cli
                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Connected")

                except socket.error:

                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Unable to connect to server")
                    continue

            case 1:
                sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock_ser.bind(('0.0.0.0', 43568))
                sock_ser.listen(1)
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Listening...")
                need_to_continue = False
                try:
                    async with asyncio.TaskGroup() as group:
                        accept_task = group.create_task(asyncio.to_thread(sock_ser.accept))
                        conn, addr = await accept_task
                except* Done:
                    need_to_continue = True
                except* CancelledError:
                    pass
                if need_to_continue:
                    continue
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Connected to {addr[0]}")

            case 2:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Script is stopped")
                return

        try:

            async with asyncio.TaskGroup() as group:

                group.create_task(listener(conn, output_file_queue, listener_safe_queue, Lock ))
                group.create_task(sender(conn, input_queue, sender_safe_queue, Lock ))
                group.create_task(second_user_input_manager(input_queue, output_file_queue))

        except* Done:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Done")

        except* ConnError:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Connection aborted")

        except* socket.error:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Connection aborted")

        finally:
            conn.close()
            await cleanup(output_file_queue, input_queue, listener_safe_queue, sender_safe_queue)



async def listener(sock: socket.socket, output_file_queue: asyncio.Queue, safe_queue: asyncio.Queue, lock: asyncio.Lock):
    dec = codecs.getincrementaldecoder("unicode_escape")("replace")
    while True:
        working_file = None

        current_length = 0
        remains = 8
        prefix = b''
        while current_length != 8:
            data = await asyncio.to_thread(sock.recv, remains)
            length = len(data)
            if length == 0:
                raise ConnError
            prefix += data
            current_length += length
            remains -= length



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
        user_input_task = asyncio.to_thread(input, "$ ")
        user_input = await user_input_task

        if len(user_input) == 0:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")
            continue

        if user_input[0] == '!':

            lexemes = user_input[1:].split()

            if len(lexemes) == 0:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")
                continue

            match lexemes[0]:

                case "read_from":

                    try:

                        assert len(lexemes) == 2
                        input_file = open(lexemes[1], "rb")
                        await input_queue.put(input_file)

                    except AssertionError:

                        print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")

                    except FileNotFoundError:

                        print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] File not found")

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

                case "exit":
                    raise Done

                case "help":
                    print(user_help)

                case _:

                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")

            continue

        input_queue.put_nowait(user_input)



def first_user_input_manager():
    while True:
        user_input = input("Enter the mode: ")
        if len(user_input) == 0:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid mode")
            continue
        if user_input[0] == '!':
            lexemes = user_input[1:].split()
            if len(lexemes) != 1:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")
                continue
            match lexemes[0]:
                case "exit":
                     return 2
                case "help":
                    print(user_help)
                    continue
                case _:
                    print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")
                    continue
        match user_input:
            case "0":
                return 0
            case "1":
                return 1
            case _:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")



def third_user_input_manager():
    while True:

        user_input = input("Enter the IP: ")

        if len(user_input) == 0:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid IP")
            continue

        if user_input[0] == '!':
            lexemes = user_input[1:].split()

            if len(lexemes) == 0:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")
                continue

            if (len(lexemes)) == 1:
                match lexemes[0]:
                    case "exit":
                        return 0

                    case "help":
                        print(user_help)
                        continue

                    case _:
                        print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid input")

        if user_input == 'localhost' or user_input == 'local':
            return "localhost"

        ip_bytes = user_input.split(".")
        if len(ip_bytes) != 4:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid IP")
            continue
        valid = 0
        for byte in ip_bytes:
            try:
                if 0 <= int(byte) <= 255:
                    valid += 1
            except ValueError:
                break
        if valid == 4:
            return user_input
        else:
            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Invalid IP")
            continue



async def cleanup(*args):
    for queue in args:
        while queue.qsize() > 0:
            value = await queue.get()
            value_type = type(value)
            if value_type == io.BufferedReader or value_type == io.BufferedWriter:
                value.close()



asyncio.run(main())