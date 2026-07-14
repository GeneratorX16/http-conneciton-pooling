import contextlib
import socket
import queue
import time


class ThreadPool:
    def __init__(
        self, 
        host: str, 
        port: int,
        max_size: int,
        timeout: float = 1.0
    ):

        self.host = host
        self.port = port
        self.pool : queue.Queue[socket.socket] = queue.Queue(maxsize=max_size)
        self.timeout = timeout

    def _create_connection(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.connect((self.host, self.port))
        return s
    
    def _is_alive(self, s: socket.socket):
        try:
            data = s.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT)
            return len(data) > 0
        except BlockingIOError:
            return True
        except OSError: 
            return False
    
    @contextlib.contextmanager
    def acquire(self):
        conn = None
        try:
            conn = self.pool.get_nowait()
            if not self._is_alive(conn):
                conn.close()
                conn = self._create_connection()
        except queue.Empty:
            conn = self._create_connection()
        
        try:
            yield conn
        
        finally:
            try:
                self.pool.put_nowait(conn)

            except queue.Full:
                conn.close()

host = "104.21.4.210"
port = 80
message = "GET / HTTP/1.1\r\nHost: httpforever.com\r\n\r\n".encode("utf-8")
multiple_pool = ThreadPool(host, port, 3)
single_pool = ThreadPool(host, port, 1)


def send_request_using_pool(pool: ThreadPool, data: bytes) -> bytes:
    with pool.acquire() as conn:
        conn.sendall(data)
        conn.recv(4096)

def send_request_without_pool(host: str, port: int, message: bytes):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.connect((host, port))
        s.sendall(message)
        s.recv(4096)

def send_request_simple(host: str, port: int, message: bytes, count: int):
    total_time = 0
    for _ in range(count):
        start = time.perf_counter()
        send_request_without_pool(host, port, message)
        total_time += (time.perf_counter() - start)
    average_time = total_time/count
    print(f"Average time taken for {count} requests with no pooling or connection reuse: {average_time}")
    return average_time
    


def send_request_pool(count: int):
    total_time = 0
    for _ in range(count):
        start = time.perf_counter()
        send_request_using_pool(multiple_pool, message)
        time_taken = time.perf_counter() - start
        total_time += time_taken
    average_time = total_time/count
    print(f"Average time taken for {count} requests with multiple pool: {average_time}")
    return average_time

if __name__ == "__main__":
    count = 100
    avg_time_reuse = send_request_pool(count)
    avg_time_no_reuse = send_request_simple(host, port, message, count)
    print(f"Performance improvement: {((avg_time_no_reuse - avg_time_reuse)/avg_time_no_reuse)*100:.3f}%")