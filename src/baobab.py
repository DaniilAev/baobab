import asyncio, socket



async def main():
    sock_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_ser = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock_cli.bind(('0.0.0.0', 43567))
    sock_ser.bind(('0.0.0.0', 43568))

    while True:

        mode = getmode()

        match mode:
            case 0:
                ip = get_ip()

                try:
                    sock_cli.connect((ip, 43568))

                except socket.error:
                    print("Unable to connect to server")
                    continue

                break

            case 1:

                sock_ser.listen(1)
                print("Listening")
                conn, addr = sock_ser.accept()
                ip = addr[0]

                break

        listen_task = asyncio.create_task(listener(sock_cli, ip))


        await asyncio.gather(listen_task)



async def listener(sock: socket.socket, addr: str):
    pass



def getmode() -> int:
    while True:

        try:
            mode = int(input("Enter the mode: "))

        except ValueError:
            print("Invalid mode")
            continue

        if mode != 0 and mode != 1:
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