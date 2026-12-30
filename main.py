# Write your solution here
import socket



if __name__ == "__main__":



    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # binding and listening
    server_socket.bind(('0.0.0.0', 6379))
    server_socket.listen(5)
    # print('Server is waiting for a client...')
    # waiting for a client to connect
    while True:
        client_socket, client_address = server_socket.accept()
        # print('Connected by', client_address)
        # receiving the request
        data = client_socket.recv(1024)
        message = data.decode()
        if message == '+PING\r\n':

            # print('Received:', message)
            # sending the response
            response = '+PONG\r\n'
            client_socket.sendall(response.encode())
        elif message == '+EXIT\r\n':
            break
        else:
            response = '-Unknown command!\r\n'
            client_socket.sendall(response.encode())
    # closing the connections
    client_socket.close()
    server_socket.close()

    # Call your server handling logic here

