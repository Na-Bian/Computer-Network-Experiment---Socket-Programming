# 数据包编码与解码

import struct

# 定义数据包格式

RRQ = 1
WRQ = 2
DATA = 3
ACK = 4
ERROR = 5


def pack_rrq_or_wrq(file_name, mode, op_code):
    """打包RRQ或WRQ请求包"""
    # RRQ/WRQ包格式：操作码RRQ/WRQ(2字节) + 文件名 + \0 + 传输模式 + \0
    # struct.pack：'!'表示网络字节序（大端）
    packet = struct.pack('!H', op_code)  # 首先打包操作码，H表示无符号短整数（2字节）
    packet += (file_name + '\0').encode('ascii')  # 文件名以\0结尾，用ASCII编码为有符号字节
    packet += (mode + '\0').encode('ascii')  # 传输模式以\0结尾，用ASCII编码为有符号字节
    return packet


def unpack_rrq_or_wrq(packet):
    """解包RRQ或WRQ请求包"""
    # struct.unpack：按format格式串解包数据并返回一个元组
    op_code = struct.unpack('!H', packet[:2])[0]  # packet的前2个字节操作码
    remainder = packet[2:].split(b'\x00')  # 剩余部分按\0分割
    filename = remainder[0].decode('ascii')  # 文件名
    mode = remainder[1].decode('ascii')  # 传输模式
    return op_code, filename, mode


def pack_data(block_number, data):
    """打包DATA数据包"""
    # DATA包格式：操作码DATA(2字节) + 块号(2字节) + 数据
    return struct.pack('!HH', DATA, block_number) + data


def unpack_data(packet):
    """解包DATA数据包"""
    op_code, block_number = struct.unpack('!HH', packet[:4])
    data = packet[4:]
    return op_code, block_number, data


def pack_ack(block_number):
    """打包ACK确认包"""
    # ACK包格式：操作码ACK(2字节) + 块号(2字节)
    return struct.pack('!HH', ACK, block_number)


def unpack_ack(packet):
    """解包ACK确认包"""
    op_code, block_number = struct.unpack('!HH', packet[:4])
    return op_code, block_number


def pack_error(error_code, error_msg):
    """打包ERROR错误包"""
    # ERROR包格式：操作码ERROR(2字节) + 错误码(2字节) + 错误消息 + \0
    packet = struct.pack('!HH', ERROR, error_code)
    packet += (error_msg + '\0').encode('ascii')
    return packet


def unpack_error(packet):
    """解包ERROR错误包"""
    op_code, error_code = struct.unpack('!HH', packet[:4])
    error_msg = packet[4:-1].decode('ascii')  # 去掉最后的\0
    return op_code, error_code, error_msg
