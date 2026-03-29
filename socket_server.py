# -*- coding: utf-8 -*-
#!/usr/bin/env python3
import socket
import sys

def start_server(host='localhost', port=9999):
    """启动一个简单的 TCP socket 服务器"""
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    
    # 设置端口重用，避免 Address already in use 错误
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        server_socket.bind((host, port))
        server_socket.listen(1)
        print(f"✅ Socket 服务器已启动！")
        print(f"   监听地址: {host}:{port}")
        print(f"   等待 Spark 程序连接...")
        print(f"   (按 Ctrl+C 停止服务器)")
        print("-" * 50)
        
        # 接受连接
        client_socket, client_address = server_socket.accept()
        print(f"✅ Spark 程序已连接！来自: {client_address}")
        print(f"现在可以输入 JSON 数据了，每行一条，按回车发送：")
        print("-" * 50)
        
        while True:
            # 从键盘读取用户输入
            data = input("> ")
            if not data:
                continue
            
            # 发送数据（需要添加换行符，因为 Spark 的 socket 源按行读取）
            message = data + '\n'
            client_socket.send(message.encode('utf-8'))
            print(f"   已发送: {data}")
            
    except KeyboardInterrupt:
        print("\n\n服务器已停止")
        sys.exit(0)
    except Exception as e:
        print(f"错误: {e}")
    finally:
        server_socket.close()

if __name__ == "__main__":
    start_server()