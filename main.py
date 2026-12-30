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

class ChannelDataBase():
    def __init__(self):
        self.channels_dict = {}

    def add_message_to_channel(self, channel_name, message):
        if channel_name not in self.channels_dict:
            self.channels_dict[channel_name] = {'message_stream': [message], 'subscribers': []}
            print('added message to channel', self.channels_dict)
            return '+OK\r\n'
        self.channels_dict[channel_name]['message_stream'].append(message)
        print('added message to channel', self.channels_dict)
        self.notify_subscribers(channel_name, message)
        return '+OK\r\n'

    def notify_subscribers(self, channel_name, message):
        # taking list of subscribers(client adresses)
        # last_message_text = self.get_last_message_from_channel(channel_name)
        print('last message text', message)
        len_message_text = len(message)
        print('len message text', len_message_text)
        len_channel_name = len(channel_name)
        message_to_send = f'*3\r\n$7\r\nmessage\r\n${len_channel_name}\r\n{channel_name}\r\n${len_message_text}\r\n{message}\r\n'
        print('message to send', message_to_send)
        subscribers_addresses = self.channels_dict[channel_name]['subscribers']
        print('subscribers addresses', subscribers_addresses)
        print('connected client base', connected_client_base.connected_client_base_dict)
        for client_address in subscribers_addresses.copy():
            print('client address', client_address)
            # this is thread
            print('connected client base dict', type(connected_client_base.connected_client_base_dict[client_address]))

            # connected_client_base.connected_client_base_dict[client_address].send_message(message_to_send)
            client = connected_client_base.connected_client_base_dict.get(client_address)

            if client is None or not client.send_message(message_to_send):
                self.channels_dict[channel_name]['subscribers'].remove(client_address)

    def add_subscriber_to_channel(self, channel_name, subscriber):
        if channel_name not in self.channels_dict:
            self.channels_dict[channel_name] = {'message_stream': [], 'subscribers': [subscriber]}
            print('added subscriber to channel', self.channels_dict)
            return '+OK\r\n'
        self.channels_dict[channel_name]['subscribers'].append(subscriber)
        print('added subscriber to channel', self.channels_dict)
        return '+OK\r\n'

    def get_last_message_from_channel(self, channel_name):
        # if channel dosn't exist
        if channel_name not in self.channels_dict:
            return '$-1\r\n'

        # if no messages in channel
        if len(self.channels_dict[channel_name]['message_stream']) == 0:
            return '$-1\r\n'
        return self.channels_dict[channel_name]['message_stream'][-1]
        # returns the message ready to use
        # message_length = len(self.channels_dict[channel_name]['message_stream'][-1])
        # return f'${message_length}\r\n{self.channels_dict[channel_name]["message_stream"][-1]}\r\n'

    def get_subscribers_list_from_channel(self, channel_name):
        # if no channel
        if channel_name not in self.channels_dict:
            return '$-1\r\n'
        # if no message in the channel
        if len(self.channels_dict[channel_name]['subscribers']) == 0:
            return '$-1\r\n'
        # returns list of subscribers
        return self.channels_dict[channel_name]['subscribers']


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

class ConnectedClientBase:
    def __init__(self):
        self.connected_client_base_dict = {}

    # creating thread
    def add_connected_client(self, client_socket, client_address):
        self.connected_client_base_dict[client_address] = MyConnectedClient(client_socket, client_address)
        client_thread = threading.Thread(
            target=self.connected_client_base_dict[client_address].handle_client,
            args=(client_socket, client_address),
            daemon=True
        )
        print('connected clientc keys',self.connected_client_base_dict.keys())
        # starting the thread
        client_thread.start()

class MyConnectedClient:
    def __init__(self, client_socket, client_address):
        self.client_socket = client_socket
        self.client_address = client_address

    def send_message(self, message_to_send):
        print('sending message', message_to_send)

        try:
            self.client_socket.sendall(message_to_send.encode())
            return True
        except OSError:
            print('Connection with', self.client_address, 'was lost during sending message')
            return False

    def handle_client(self, client_socket, client_address):
    # handling the client connection
        try:
            with self.client_socket:
                while True:
                    print("loop",client_address)
                    data = self.client_socket.recv(1024)
                    if not data:
                        break
                    message = data.decode()
                    print(message)
                    response = self.handle_message(message)
                    if response:
                        self.client_socket.sendall(response.encode())


        # if connection error
        except ConnectionError, OSError:
            print('Connection with', self.client_address, 'was lost')
            self.client_socket.close()

        finally:
            connected_client_base.connected_client_base_dict.pop(
                self.client_address, None
            )

            for channel in channel_database.channels_dict.values():
                if self.client_address in channel['subscribers']:
                    channel['subscribers'].remove(self.client_address)

        print('End of handling client', self.client_address)

    def handle_message(self, message):
        if self.parse_ok(message):
            message_split = message.split('\r\n')
            # print(message_split)
            # Answering with PONG after receiving PING
            if message_split[2] == 'PING':  # '*1\r\n$4\r\nPING\r\n':
                # print('Received:', message)
                # sending the response
                return '+PONG\r\n'

            # closing the connection after receiving EXIT message
            elif message_split[2] == 'EXIT':  # '*1\r\n$4\r\nEXIT\r\n':
                stop_event.set()
                # print(stop_event)
                self.client_socket.close()
                return None

            # after receiving STOP message server will stop
            elif message_split[2] == 'STOP':
                stop_event.set()
                return None

            # after receiving ECHO message command server will send back the message
            elif message_split[2] == 'ECHO':
                return '\r\n'.join(message_split[3:])
                # response = '+' + message_split[4] + '\r\n'
                # client_socket.sendall(response.encode())

            # adding data to the database
            elif message_split[2] == 'SET' and not 'EX' in message_split:
                return my_database.set(message_split[4], message_split[6])
                # client_socket.sendall(response.encode())
            elif message_split[2] == 'SET' and message_split[7] == 'EX':
                return my_database.set(message_split[4], message_split[6], message_split[8])
                client_socket.sendall(response.encode())

            # getting data from the database
            elif message_split[2] == 'GET':
                return my_database.get(message_split[4])
                # client_socket.sendall(response.encode())

            # deleting data from the database
            elif message_split[2] == 'DEL':
                return my_database.delete(message_split[4])
                # client_socket.sendall(response.encode())

            elif message_split[2] == 'SUBSCRIBE':
                return channel_database.add_subscriber_to_channel(message_split[4], self.client_address)

                # client_socket.sendall(response.encode())

            elif message_split[2] == 'PUBLISH':
                return channel_database.add_message_to_channel(message_split[4], message_split[6])

                # sending to all subscribers
                # client_socket.sendall(message_to_send.encode())

            # other, not known command
            else:
                return '-Unknown command!\r\n'
                # client_socket.sendall(response.encode())

        # after parsing not ok message below and closing connection
        else:
            return '-Parsing error!\r\n'
        #     client_socket.sendall(response.encode())
        # # closing the connections
        # print('closing connection')

    # parsing the message from client, returns True if the message is valid, False otherwise
    def parse_ok(self, message_inner):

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
        if number_of_bulk_strings != 3 and 'SUBSCRIBE' in message_inner:
            return False
        # if number_of_bulk_strings != 3 and 'UNSUBSCRIBE' in message_inner:
        #     return False
        if number_of_bulk_strings != 4 and 'PUBLISH' in message_inner:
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

        # checking each next bulk string

        for i in range(1, number_of_bulk_strings):
            # print(message_split[i][-2:])

            # checks if ends with \r\n
            try:
                if message_split[i][-2:] != '\r\n':
                    # print('f5')
                    return False
            except IndexError:
                # print('f6')
                return False
            bulk_split = message_split[i][:-2].split('\r\n')
            # print(bulk_split)
            # checks if bulk string is composed from two parts with \r\n inside
            if len(bulk_split) != 2:
                # print('f7')
                return False

            # checks the validity of declared length of bulk message/command
            try:
                declared_length_of_command = int(bulk_split[0])
            except ValueError:
                return False
            if declared_length_of_command != len(bulk_split[1]):
                return False
        return True


def main():

    # Call your server handling logic here
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # binding and listening
    server_socket.bind(('0.0.0.0', 6379))
    server_socket.listen(5)
    server_socket.settimeout(1.5)
    print('Server is waiting for a client...')

    # waiting for a client to connect
    while not stop_event.is_set():
        try:
            client_socket, client_address = server_socket.accept()
            print('Client connected:', client_socket, client_address)
            print('Client address:', client_address[1])
        except socket.timeout:
            continue
        # creating a new thread for client in thread base
        connected_client_base.add_connected_client(client_socket, client_address)

    # closing the server socket
    server_socket.close()

if __name__ == "__main__":
    # starting database object
    my_database = RedisDataBase()
    channel_database = ChannelDataBase()
    connected_client_base = ConnectedClientBase()
    main()



