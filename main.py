# Write your solution here
import socket
from datetime import datetime, timedelta
import threading
total_messages_lock = threading.Lock()
stop_event = threading.Event()

# Then you add the actual commands and arguments as "bulk strings."
# Each bulk string uses this pattern:
# $<length>\r\n<data>\r\n where <length> is how many characters are in your string,
# and <data> is your actual command or argument.

class RedisDataBase:
    def __init__(self):
        self.data = {}

    def set(self, key, value, expiration_time=None):
        if not expiration_time:
            self.data[key] = [value, expiration_time]
            return '+OK\r\n'
        try:
            seconds_to_expire = int(expiration_time)
        except ValueError:
            return '$-1\r\n'
        if seconds_to_expire <= 0:
            return '$-1\r\n'
        counted_expiration_time = datetime.now() + timedelta(seconds=seconds_to_expire)
        self.data[key] = [value, counted_expiration_time]
        return '+OK\r\n'

    def get(self, key):
        try:
            value = self.data[key]
        except KeyError:
            return '$-1\r\n'
        if not value[1] or value[1] > datetime.now():
            return f'${len(value[0])}\r\n{value[0]}\r\n'
        else:
            self.data.pop(key)
            return '$-1\r\n'

    def delete(self, key):
        try:
            del self.data[key]
        except KeyError:
            return '$-1\r\n'
        return '+OK\r\n'


def parse_ok(message_inner):

    # first letter must be '*'
    if message_inner[0] != '*':
        # print('1')
        return False

    message_split = message_inner.split('$')
    # print(message_split)
    number_of_bulk_strings = len(message_split)

    if number_of_bulk_strings != 3 and 'ECHO' in message_inner:
        return False
    if number_of_bulk_strings != 2 and 'PING' in message_inner:
        return False
    if number_of_bulk_strings != 2 and 'EXIT' in message_inner:
        return False
    if number_of_bulk_strings != 3 and 'GET' in message_inner:
        return False
    if number_of_bulk_strings != 3 and 'DEL' in message_inner:
        return False
    if 'EX' in message_inner and 'SET' in message_inner:  # example:    *5\r\n$3\r\nSET\r\n$4\r\nteam\r\n$8\r\nX-Factor\r\n$2\r\nEX\r\n$1\r\n5\r\n
        if number_of_bulk_strings != 6:
            return False
        try:
            seconds_to_expire = int(message_split[5].split('\r\n')[1])
        except ValueError:
            return False
        if seconds_to_expire <= 0:
            return False
    if number_of_bulk_strings != 4 and 'SET' in message_inner and not 'EX' in message_inner:
        return False

    # checking declared number of bulk strings
    # print(message_split[0][1:-2])
    try:
        message_declared_length = int(message_split[0][1:-2])
    except ValueError:
        # print('f2')
        return False
    if message_declared_length != number_of_bulk_strings - 1:
        # print('f3')
        return False

    # checking last characters of first bulk string
    # print(message_split[0][-2:])
    if message_split[0][-2:] != '\r\n':
        # print('f4')
        return False

    # checking each next bullk

    for i in range(1, number_of_bulk_strings):
        # print(message_split[i][-2:])
        try:
            if message_split[i][-2:] != '\r\n':
                # print('f5')
                return False
        except IndexError:
            # print('f6')
            return False
        bulk_split = message_split[i][:-2].split('\r\n')
        # print(bulk_split)
        if len(bulk_split) != 2:
            # print('f7')
            return False
        try:
            declared_length_of_command = int(bulk_split[0])
        except ValueError:
            return False
        if declared_length_of_command != len(bulk_split[1]):
            return False
    return True

def handle_client(client_socket, client_address):
    # TODO nieskończone
    print('Connected by', client_address)
    # receiving the request

    try:
        with client_socket:
            while True:
                data = client_socket.recv(1024)
                if not data:
                    break
                message = data.decode()
                print(message)
                if parse_ok(message):
                    message_split = message.split('\r\n')
                    # print(message_split)
                    if message_split[2] == 'PING':  # '*1\r\n$4\r\nPING\r\n':

                        # print('Received:', message)
                        # sending the response
                        response = '+PONG\r\n'
                        client_socket.sendall(response.encode())
                    elif message_split[2] == 'EXIT':  # '*1\r\n$4\r\nEXIT\r\n':
                        stop_event.set()
                        print(stop_event)
                        client_socket.close()
                        break
                    elif message_split[2] == 'STOP':
                        stop_event.set()
                        break
                    elif message_split[2] == 'ECHO':
                        response = '\r\n'.join(message_split[3:])
                        # response = '+' + message_split[4] + '\r\n'
                        client_socket.sendall(response.encode())

                    elif message_split[2] == 'SET' and not 'EX' in message_split:
                        response = my_database.set(message_split[4], message_split[6])
                        client_socket.sendall(response.encode())
                    elif message_split[2] == 'SET' and message_split[7] == 'EX':
                        response = my_database.set(message_split[4], message_split[6], message_split[8])
                        client_socket.sendall(response.encode())
                    elif message_split[2] == 'GET':
                        response = my_database.get(message_split[4])
                        client_socket.sendall(response.encode())
                    elif message_split[2] == 'DEL':
                        response = my_database.delete(message_split[4])
                        client_socket.sendall(response.encode())
                    else:
                        response = '-Unknown command!\r\n'
                        client_socket.sendall(response.encode())
                else:
                    response = '-Parsing error!\r\n'
                    client_socket.sendall(response.encode())
                # closing the connections
                print('closing connection')

    except ConnectionError:
        print('Connection with', client_address, 'was lost')
    # client_socket.close()



def main():      # Call your server handling logic here

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # binding and listening
    server_socket.bind(('0.0.0.0', 6379))
    server_socket.listen(5)
    server_socket.settimeout(0.5)
    print('Server is waiting for a client...')
    # waiting for a client to connect



    while not stop_event.is_set():
        try:
            client_socket, client_address = server_socket.accept()
        except socket.timeout:
            continue
        client_thread = threading.Thread(
            target=handle_client,
            args=(client_socket, client_address),
            daemon=True
        )
        client_thread.start()
    server_socket.close()

if __name__ == "__main__":
    my_database = RedisDataBase()
    main()



