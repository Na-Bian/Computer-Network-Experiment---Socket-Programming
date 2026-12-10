# TFTP 线程

from packet_process import *
from time import *
from socket import *
import os
import logging

# 配置参数

TimeoutInterval = 5  # 超时时间间隔（秒）
MaxRetries = 5  # 设置最大重传次数


# 配置日志记录
def setup_logging():
    """日志配置模块"""
    # 检查是否已经配置过，避免重复配置
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.DEBUG,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler("tftp_server.log"),
                logging.StreamHandler()  # 同时输出到控制台
            ]
        )


# 在模块加载时调用
setup_logging()


class TFTPSession:
    def __init__(self, initial_packet, client_address):
        self.packet = initial_packet
        self.client_address = client_address
        # 为此会话创建一个新的UDP套接字
        self.session_socket = socket(AF_INET, SOCK_DGRAM)
        self.session_socket.settimeout(TimeoutInterval)  # 设置超时时间
        # 初始化块编号、文件名与传输模式
        self.block_number = 0
        self.filename = None
        self.mode = None
        self.logger = logging.getLogger(__name__)  # 获取模块级别的日志记录器

    def main(self):
        """处理传输请求的主函数"""
        # 解析RRQ或WRQ请求包
        opcode, self.filename, self.mode = unpack_rrq_or_wrq(self.packet)

        try:
            if opcode == RRQ:
                self.logger.info(
                    f"Received RRQ download request from {self.client_address}, filename: {self.filename}, mode: {self.mode}")
                self.download()  # 处理下载请求
            else:  # opcode为WRQ
                self.logger.info(
                    f"Received WRQ upload request from {self.client_address}, filename: {self.filename}, mode: {self.mode}")
                self.upload()  # 处理上传请求

        except Exception as error:  # 遇到其他异常
            self.logger.error(f"Error during TFTP session: {str(error)}")
            self.send_error(0, str(error))

        finally:
            self.session_socket.close()

    def download(self):
        """处理文件下载请求（RRQ）"""

        # 检查文件是否存在
        if not os.path.exists(self.filename):
            self.logger.error(f"File {self.filename} not found!")
            self.send_error(1, "File not found!")
            return

        # 确定读取文件模式，若传输模式为netascii，则用'r'（文本格式），若为octet，则用'rb'（二进制格式）
        file_mode = 'r' if self.mode == 'netascii' else 'rb'

        with open(self.filename, file_mode) as file:
            if self.mode == 'netascii':
                data = file.read().encode('ascii')  # 转换为netascii格式并编码为字节
            else:
                data = file.read()  # 直接读取二进制数据

        # 初始化块编号与传输统计量
        self.block_number = 1
        start_time = time()
        sent_bytes = 0  # sent_bytes用于统计已发送的字节数
        total_size = len(data)

        # 分块发送文件数据
        offset = 0  # 当前数据偏移量

        self.logger.info(f"Starting file transfer: {self.filename}, total size: {total_size} bytes")

        last_packet_sent = False

        while not last_packet_sent:

            # 获取当前数据块
            block = data[offset:offset + 512]
            current_block_size = len(block)

            # 发送当前数据包
            current_packet_sent = False
            retries = 0  # 重传计数器

            while not current_packet_sent and retries < MaxRetries:
                try:
                    packet = pack_data(self.block_number, block)  # 打包DATA数据包
                    self.session_socket.sendto(packet, self.client_address)  # 发送数据包
                    self.logger.debug(
                        f"Successfully sent DATA packet: {self.block_number}, size: {current_block_size} bytes")

                    # 等待ACK确认
                    ack_packet, _ = self.session_socket.recvfrom(4)  # ACK包大小为4字节
                    ack_opcode, ack_block_number = unpack_ack(ack_packet)

                    if ack_opcode == ACK and ack_block_number == self.block_number:
                        # 成功收到正确的ACK确认
                        current_packet_sent = True
                        sent_bytes += current_block_size  # 更新已发送字节数
                        offset += len(block)  # 更新偏移量
                        self.logger.debug(f"Received ACK for block: {ack_block_number}")

                        # 检查是否为最后一个数据块
                        if current_block_size < 512:
                            last_packet_sent = True
                            self.logger.debug("Last DATA packet sent, transfer complete!")

                    else:  # 收到非预期的ACK确认
                        self.logger.warning(
                            f"Received incorrect ACK packet, expected block: {self.block_number}, received block: {ack_block_number}")
                        retries += 1  # 准备重传

                except timeout:  # 超时重传
                    retries += 1
                    self.logger.warning(
                        f"Data packet: {self.block_number} ACK timeout, retrying, attempt: {retries}...")

                    if retries == MaxRetries:
                        self.logger.error("Reached maximum retry limit, transfer failed!")
                        self.send_error(0, f"Data packet {self.block_number} ACK timeout, transfer failed!")
                        return

            if current_packet_sent:  # 当前数据包已发送
                self.block_number = (self.block_number + 1) % 65536  #更新块号，模65536的运算
            else:
                return  # 否则传输失败

        # 计算吞吐量
        duration = time() - start_time
        throughput = (sent_bytes / duration) / 1024  # KB/s
        self.logger.info(f"File sent: {self.filename}, total: {sent_bytes} bytes, throughput: {throughput:.2f} KB/s")

    def upload(self):
        """处理文件上传请求（WRQ）"""

        # 检查文件是否已存在
        if os.path.exists(self.filename):
            self.logger.warning(f"File {self.filename} already exists!")
            self.send_error(6, "File already exists!")
            return

        # 发送初始ACK包，块号为0
        ack_packet = pack_ack(0)
        self.session_socket.sendto(ack_packet, self.client_address)
        self.logger.debug("Sent initial ACK packet with block number 0, waiting for data...")

        # 确定写入文件模式，若传输模式为netascii，则用'w'（文本格式），若为octet，则用'wb'（二进制格式）
        file_mode = 'w' if self.mode == 'netascii' else 'wb'

        # 初始化块编号与传输统计量
        self.block_number = 1  # 客户端从块号1开始发送数据
        start_time = time()
        received_bytes = 0  # received_bytes用于统计已接收的字节数

        # 分块接收文件数据
        with open(self.filename, file_mode) as file:
            last_packet_received = False  # 标志最后一个数据包是否已接收

            while not last_packet_received:
                current_packet_received = False  # 标志当前数据包是否已接收
                retries = 0  # 重传计数器

                while not current_packet_received and retries < MaxRetries:
                    try:
                        # 接收数据包
                        packet, _ = self.session_socket.recvfrom(516)  # DATA包最大大小为516字节
                        data_opcode, data_block_number, data = unpack_data(packet)

                        if data_opcode == DATA:
                            if data_block_number == self.block_number:  # 收到正确的数据包
                                # 写入文件
                                if self.mode == 'netascii':
                                    file.write(data.decode('ascii'))  # 解码为文本格式并写入文件
                                else:
                                    file.write(data)  # 直接写入二进制数据

                                received_bytes += len(data)
                                self.logger.debug(
                                    f"Successfully received DATA packet: {data_block_number}, size: {len(data)} bytes")

                                # 发送ACK确认包
                                ack_packet = pack_ack(self.block_number)
                                self.session_socket.sendto(ack_packet, self.client_address)

                                current_packet_received = True

                                # 检查是否为最后一个数据块
                                if len(data) < 512:
                                    last_packet_received = True
                                    self.logger.debug("Last DATA packet received, transfer complete!")

                            elif data_block_number < self.block_number:  # 收到此前已接收过的数据包
                                self.logger.warning(
                                    f"Received duplicate DATA packet, expected block: {self.block_number}, received block: {data_block_number}")
                                ack_packet = pack_ack(data_block_number)  # 重传ACK确认包
                                self.session_socket.sendto(ack_packet, self.client_address)

                            else:  # 收到错误（未来）的数据包
                                self.logger.error(
                                    f"Received out-of-order DATA packet, expected block: {self.block_number}, received block: {data_block_number}")
                                self.send_error(0, "Unexpected DATA packet received!")
                                return

                        else:  # 收到错误的操作码
                            self.logger.error(f"Received illegal opcode: {data_opcode}")
                            self.send_error(4, "Illegal TFTP operation!")
                            return

                    except timeout:
                        retries += 1
                        self.logger.warning(
                            f"Data packet: {self.block_number} receive timeout, retrying, attempt: {retries}...")

                        if retries == MaxRetries:
                            self.logger.error("Reached maximum retry limit, transfer failed!")
                            self.send_error(0, f"Data packet {self.block_number} receive timeout, transfer failed!")
                            return

                if current_packet_received:  # 当前数据包已接收
                    self.block_number = (self.block_number + 1) % 65536  # 更新块号，模65536的运算
                else:
                    return  # 否则传输失败

        # 计算吞吐量
        duration = time() - start_time
        throughput = (received_bytes / duration) / 1024  # KB/s
        self.logger.info(
            f"Received file: {self.filename}, total: {received_bytes} bytes, throughput: {throughput:.2f} KB/s")

    def send_error(self, error_code, error_msg):
        """发送ERROR错误包"""
        error_packet = pack_error(error_code, error_msg)
        self.session_socket.sendto(error_packet, self.client_address)
        self.logger.error(f"Sent ERROR packet to {self.client_address}, code: {error_code}, message: {error_msg}")
