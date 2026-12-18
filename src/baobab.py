import asyncio, socket

async def main():
    sock_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_cli.bind(('0.0.0.0', 43567))
    sock_ser.bind(('0.0.0.0', 43568))

    input_queue = asyncio.Queue()
    output_queue = asyncio.Queue()

    while True:

        listen_task = None
        sender_task = None

        mode = getmode()

        match mode:

            case 0:
                ip = get_ip()

                try:
                    sock_cli.connect((ip, 43568))

                    listen_task = asyncio.create_task(listener(sock_cli, ip, output_queue))
                    sender_task = asyncio.create_task(sender(sock_cli, input_queue))

                except socket.error:
                    print("Unable to connect to server")
                    continue

            case 1:
                sock_ser.listen(1)
                print("Listening")
                conn, addr = sock_ser.accept()
                ip = addr[0]

                listen_task = asyncio.create_task(listener(sock_cli, ip, output_queue))
                sender_task = asyncio.create_task(sender(sock_cli, input_queue))

            case 2:
                print("Script is being stopped")
                return

        await asyncio.gather(listen_task, sender_task)



async def listener(sock: socket.socket, addr: str, output_queue: asyncio.Queue):
    pass

async def sender(sock: socket.socket, input_queue: asyncio.Queue):
    pass

def getmode() -> int:
    while True:

        try:
            raw_mode = input("Enter the mode: ")

            if raw_mode == "!stop":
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