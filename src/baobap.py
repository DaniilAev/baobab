import asyncio, socket


async def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(('0.0.0.0', 43567))
    mode = -1
    while True:
        while not mode in (0, 1):
            try:
                mode = int(input("Input the mode: "))
            except ValueError:
                print("Invalid mode")
            if mode == 0:
                print("Server mode started")
                sock.listen(1)
                conn, addr = sock.accept()
            elif mode == 1:
                suc = 0
                while suc == 0:
                    raw_addr = input("Enter the address and port: ")
                    addr, port = raw_addr.split(':')
                    if any(not (0 <= int(x) <= 255) for x in addr.split(".")):
                        print("Invalid address")
                        continue
                    port = int(port)
                    if not 1 <= port <= 65535:
                        print("Invalid port")
                        continue
                    suc = 1
                print("Client mode started")
                sock.connect((addr, port))
            else:
                print("Invalid mode")

async def listener(sock: socket.socket):
    pass
