# 主服务器程序，在69号端口监听客户端请求

from socket import *
import struct
import threading
from tftp_session import TFTPSession

# 配置参数

TFTP_PORT = 69
BUFFER_SIZE = 516  # TFTP数据包的最大大小由DATA包指示，最多含有512字节数据，加上2字节的操作码和2字节的块号


def main():
    # 创建UDP Socket并绑定到69端口
    server_socket = socket(AF_INET, SOCK_DGRAM)  # 指示使用UDP套接字
    server_socket.bind(('0.0.0.0', TFTP_PORT))  # 绑定端口，'0.0.0.0'表示监听所有可用的网络接口
    print(f"Starting TFTP server on port {TFTP_PORT}...")

    while True:
        try:
            # 接收客户端请求
            packet, client_address = server_socket.recvfrom(BUFFER_SIZE)
            print(f"Received request from {client_address}")

            # 解析操作码类型
            op_code = struct.unpack('!H', packet[:2])[0]
            if op_code in (1, 2):  # 若是RRQ或WRQ请求
                # 创建并启动一个新的线程处理此客户端请求
                session = TFTPSession(packet, client_address)
                session_thread = threading.Thread(target=session.main)  # 启动会话处理函数
                session_thread.daemon = True  # 设置为守护线程，主线程退出时自动结束
                session_thread.start()

        except KeyboardInterrupt:  # 按下 Ctrl+C 主动关闭服务器
            print("\nShutting down the server...")
            break

        except Exception as error:  # 遇到其他异常
            print(f"Error: {error}!")

    server_socket.close()


if __name__ == '__main__':
    main()
