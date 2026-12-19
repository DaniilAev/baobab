import asyncio, socket
from io import BufferedReader


async def main():
    sock_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_cli.bind(('0.0.0.0', 43567))
    sock_ser.bind(('0.0.0.0', 43568))

    while True:
        output_file_queue = asyncio.Queue(maxsize= 10)
        input_queue = asyncio.Queue(maxsize= 10)
        listen_task = None
        sender_task = None
        user_input_manager_task = None

        mode = getmode()

        match mode:

            case 0:
                ip = get_ip()

                try:
                    sock_cli.connect((ip, 43568))

                    listen_task = asyncio.create_task(listener(sock_cli, output_file_queue))
                    sender_task = asyncio.create_task(sender(sock_cli, input_queue))

                except socket.error:
                    print("Unable to connect to server")
                    continue

            case 1:
                sock_ser.listen(1)
                print("Listening...")
                conn, addr = sock_ser.accept()
                ip = addr[0]

                listen_task = asyncio.create_task(listener(sock_cli, output_file_queue))
                sender_task = asyncio.create_task(sender(sock_cli, input_queue))

            case 2:
                print("Script is being stopped")
                return

        user_input_manager_task = asyncio.create_task(user_input_manager(input_queue, output_file_queue))

        await asyncio.gather(listen_task, sender_task, user_input_manager_task)



async def listener(sock: socket.socket, output_file_queue: asyncio.Queue):
    raw_input = await output_file_queue.get()
    input_type = str(type(raw_input))

    if input_type == "<class '_io.BufferedReader'>":
        pass
    elif input_type == "<class 'NoneType'>":
        return

async def sender(sock: socket.socket, input_queue: asyncio.Queue):

    while True:

        raw_input = await input_queue.get()
        input_type = str(type(raw_input))

        if input_type == "<class 'str'>":
            pass
        elif input_type == "<class '_io.BufferedReader'>":
            pass
        elif input_type == "<class 'NoneType'>":
            return

async def user_input_manager(input_queue: asyncio.Queue, output_file_queue: asyncio.Queue):
    while True:

        raw_input = await asyncio.to_thread(input, "\n$ ")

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

                    input_queue.put_nowait(None)
                    output_file_queue.put_nowait(None)

                    return

                case _:

                    print("Invalid input")

            continue

        await input_queue.put(raw_input)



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


asyncio.run(main())