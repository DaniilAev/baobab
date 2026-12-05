import asyncio, socket

async def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(('0.0.0.0', 43567))
    mode = 0
    while True:
        mode = int(input("Input mode: "))
        if mode == 0:
            pass
        elif mode == 1:
            pass
        else:
            print("Invalid mode")
