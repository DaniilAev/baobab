import asyncio, socket, time
import datetime



class Done(Exception):
    pass

class ConnError(Exception):
    pass

lock = asyncio.Lock()



async def main():
    sock_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_cli.bind(('0.0.0.0', 43567))
    sock_ser.bind(('0.0.0.0', 43568))

    while True:
        output_file_queue = asyncio.Queue()
        input_queue = asyncio.Queue()
        listener_safe_queue = asyncio.Queue()
        sender_safe_queue = asyncio.Queue()

        mode = getmode()

        match mode:

            case 0:
                ip = get_ip()

                try:
                    sock_cli.connect((ip, 43568))
                    conn = sock_cli

                except socket.error:

                    print("Unable to connect to server")
                    continue

            case 1:
                sock_ser.listen(1)
                print("Listening...")
                conn, addr = sock_ser.accept()
                print("Connected to", addr)
                ip = addr[0]

            case 2:
                print("Script is stopped")
                conn.close()
                return

        try:

            async with asyncio.TaskGroup() as group:

                group.create_task(listener(conn, output_file_queue, listener_safe_queue, lock ))
                group.create_task(sender(conn, input_queue, sender_safe_queue, lock ))
                group.create_task(user_input_manager(input_queue, output_file_queue))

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
                    remains -= 65535

                length = len(data)

                if length == 0:
                    raise ConnError

                working_file.write(data)
                current_length += length

            print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Wrote successfully")

            async with lock:
                await safe_queue.get()
                working_file.close()

        else:

            buffer = b''

            while current_length != size:

                if remains < 65535:
                    data = sock.recv(remains)
                else:
                    data = sock.recv(65535)
                    remains -= 65535

                length = len(data)
                buffer += data

                if length == 0:
                    raise ValueError("Host is not answered")

                current_length += length

            try:
                print(f"[{datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")}] Msg: {buffer.decode("unicode_escape")}")
            except:
                print("Message is not unicode")



async def sender(sock: socket.socket, input_queue: asyncio.Queue, safe_queue: asyncio.Queue, lock: asyncio.Lock):

    while True:

        raw_input = await input_queue.get()
        input_type = str(type(raw_input))
        if input_type == "<class '_io.BufferedReader'>":
            async with lock:
                working_file = raw_input
                safe_queue.put_nowait(working_file)
                working_file.read()
            #
            #
            #
            async with lock:
                (await safe_queue.get()).close()
                working_file = None

        elif input_type == "<class 'str'>":
            pass



async def user_input_manager(input_queue: asyncio.Queue, output_file_queue: asyncio.Queue):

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

                        print("Invalid input")

                    except FileNotFoundError:

                        print("File not found")

                case "stop":

                    raise Done

                case _:

                    print("Invalid input")

            continue

        input_queue.put_nowait(raw_input)



def getmode() -> int:
    while True:

        try:
            raw_mode = input("Enter the mode: ")

            if raw_mode == "!exit":
                return 2

            mode = int(raw_mode)

        except ValueError:
            print("Invalid mode")
            continue

        if mode != 0 and mode != 1 and mode != 2:
            print("Invalid mode")
            continue

        break

    return mode



def get_ip() -> str:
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

            print("Invalid ip")
            continue

        return ip



async def cleanup(*args):
    for queue in args:
        while queue.qsize() > 0:
            value = await queue.get()
            value_type = str(type(value))
            if value_type == "<class '_io.BufferedReader'>" or value_type == "<class '_io.BufferedWriter'>":
                value.close()


asyncio.run(main())