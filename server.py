#!/usr/bin/env python3
"""
Servidor HTTP multi-thread usando sockets do sistema (puro).
Reconstrução do componente Server em Dana Language para Python.
Ignora cache e adaptação. Foca no CRUD da tabela posts.

Tabela:
    CREATE TABLE IF NOT EXISTS posts (
        id INT NOT NULL AUTO_INCREMENT,
        userId INT NOT NULL,
        likes INT DEFAULT 0,
        content TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (id),
        INDEX idx_userid (userId)
    );
"""

import os
import socket
import threading
import json
import time
from datetime import datetime
from urllib.parse import urlparse
import pymysql
from pymysql.cursors import DictCursor

# =============================================================================
# CONFIGURAÇÕES (via variáveis de ambiente para containers)
# =============================================================================
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "root")
DB_NAME = os.getenv("DB_NAME", "dana_posts")
DB_PORT = int(os.getenv("DB_PORT", "3306"))
PORT = int(os.getenv("SERVER_PORT", "8080"))
SERVER_NAME = "DanaLikeServer/1.0"
DEBUG_MSG = "[Server] -"

DB_CONFIG = {
    "host": DB_HOST,
    "user": DB_USER,
    "password": DB_PASSWORD,
    "database": DB_NAME,
    "port": DB_PORT,
    "charset": "utf8mb4",
    "cursorclass": DictCursor,
    "autocommit": False
}

# =============================================================================
# REPOSITÓRIO (conexão lazy + retry)
# =============================================================================
class PostsRepository:
    def __init__(self):
        self.conn = None

    def _connect(self, max_retries=10, delay=2):
        """Tenta conectar no MySQL com retry e backoff."""
        for attempt in range(1, max_retries + 1):
            try:
                self.conn = pymysql.connect(**DB_CONFIG)
                print(f"{DEBUG_MSG} Connected to MySQL at {DB_HOST}:{DB_PORT} (attempt {attempt})", flush=True)
                return
            except Exception as e:
                print(f"{DEBUG_MSG} DB connection attempt {attempt}/{max_retries} failed: {e}", flush=True)
                if attempt < max_retries:
                    time.sleep(delay)
                else:
                    raise

    def _ensure_conn(self):
        if self.conn is None:
            self._connect()
        try:
            self.conn.ping(reconnect=True)
        except Exception:
            self._connect()

    def get_posts(self):
        self._ensure_conn()
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM posts ORDER BY created_at DESC")
            return cur.fetchall()

    def get_user_feed(self, user_id: int):
        self._ensure_conn()
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM posts WHERE userId = %s ORDER BY created_at DESC", (user_id,))
            return cur.fetchall()

    def get_post_by_id(self, post_id: int):
        self._ensure_conn()
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM posts WHERE id = %s", (post_id,))
            return cur.fetchone()

    def add_post(self, user_id: int, content: str):
        self._ensure_conn()
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO posts (userId, likes, content, created_at) VALUES (%s, %s, %s, %s)",
                (user_id, 0, content, datetime.now())
            )
            self.conn.commit()
            return cur.lastrowid

# =============================================================================
# LATENCY STORE
# =============================================================================
class LatencyStore:
    def __init__(self):
        self._times = []
        self._lock = threading.Lock()

    def store_execution_time(self, ms: int, req_info: str = ""):
        with self._lock:
            self._times.append(ms)
            if len(self._times) > 1000:
                self._times = self._times[-1000:]

    def get_current_average_latency(self):
        with self._lock:
            if not self._times:
                return 0.0
            return sum(self._times) / len(self._times)

    @staticmethod
    def get_milliseconds_execution_time_since(start: datetime):
        return int((datetime.now() - start).total_seconds() * 1000)

# =============================================================================
# HTTP UTILS
# =============================================================================
class HTTPMessage:
    def __init__(self, command, resource, query_string, mime_type, post_data, headers, socket_obj):
        self.command = command
        self.resource = resource
        self.query_string = query_string
        self.mime_type = mime_type
        self.post_data = post_data
        self.headers = headers
        self.socket = socket_obj

class HTTPResponse:
    def __init__(self, code, status, server_name, content_length, content_type, body):
        self.code = code
        self.status = status
        self.server_name = server_name
        self.content_length = content_length
        self.content_type = content_type
        self.body = body

# =============================================================================
# SERVIDOR
# =============================================================================
class WebServer:
    def __init__(self):
        self.service_status = False
        self.repo = PostsRepository()  # lazy: não conecta ainda
        self.ls = LatencyStore()
        self.logger_lock = threading.Lock()

    def log(self, msg: str):
        with self.logger_lock:
            print(f"{DEBUG_MSG} {msg}", flush=True)

    def start(self, port: int):
        host = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        host.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.service_status = True

        try:
            host.bind(("0.0.0.0", port))
        except socket.error as e:
            self.log(f"Error: failed to bind master socket: {e}")
            return

        host.listen(5)
        self.log(f"Server started on port {port}")

        while self.service_status:
            try:
                client_sock, client_addr = host.accept()
            except OSError:
                break
            t = threading.Thread(target=self.handle_request, args=(client_sock, client_addr), daemon=True)
            t.start()

        host.close()
        self.log("Server stopped.")

    def stop(self):
        self.service_status = False

    def handle_request(self, client_sock: socket.socket, client_addr):
        try:
            msg = self.read_http_request(client_sock)
            res = self.process(msg)
            if res is not None:
                self.send_response(msg, res)
            else:
                self.send_response(msg, self.build404(msg))
        except Exception as e:
            self.log(f"Error handling request from {client_addr}: {e}")
        finally:
            try:
                client_sock.close()
            except Exception:
                pass

    def read_http_request(self, sock: socket.socket) -> HTTPMessage:
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk

        header_end = data.find(b"\r\n\r\n")
        if header_end == -1:
            header_end = len(data)
            body_raw = b""
        else:
            body_raw = data[header_end + 4:]

        headers_raw = data[:header_end].decode("utf-8", errors="replace")
        lines = headers_raw.split("\r\n")
        request_line = lines[0]
        parts = request_line.split()
        command = parts[0] if len(parts) > 0 else "GET"
        full_path = parts[1] if len(parts) > 1 else "/"

        parsed = urlparse(full_path)
        resource = parsed.path
        query_string = parsed.query

        headers = {}
        mime_type = "application/json"
        content_length = 0
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                k = k.strip().lower()
                v = v.strip()
                headers[k] = v
                if k == "content-type":
                    mime_type = v
                if k == "content-length":
                    content_length = int(v)

        post_data = b""
        if content_length > 0:
            post_data = body_raw
            while len(post_data) < content_length:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                post_data += chunk

        return HTTPMessage(
            command=command,
            resource=resource,
            query_string=query_string,
            mime_type=mime_type,
            post_data=post_data.decode("utf-8", errors="replace"),
            headers=headers,
            socket_obj=sock
        )

    def process(self, req: HTTPMessage):
        if req.command == "GET":
            start = datetime.now()
            res = self.process_get_requests(req)
            execution_time = LatencyStore.get_milliseconds_execution_time_since(start)
            self.ls.store_execution_time(execution_time, req.resource)
            return res
        elif req.command == "POST":
            return self.process_post_requests(req)
        return None

    def process_get_requests(self, req: HTTPMessage):
        if req.resource == "/":
            self.log("[START] ======================")
            return self.build200(req, "Hello!")

        elif req.resource == "/end":
            self.log("[END] =======================\n\n")
            return self.build200(req, "Finish test!")

        elif req.resource == "/all":
            posts = self.repo.get_posts()
            return self.build200(req, json.dumps(posts, default=str))

        elif req.resource.startswith("/feed/"):
            parts = req.resource.split("/")
            if len(parts) >= 3:
                user_id = int(parts[2])
                posts = self.repo.get_user_feed(user_id)
                return self.build200(req, json.dumps(posts, default=str))
            return None

        elif req.resource.startswith("/post/"):
            parts = req.resource.split("/")
            if len(parts) >= 3:
                post_id = int(parts[2])
                post = self.repo.get_post_by_id(post_id)
                if post:
                    self.log(f"post {post_id} loaded from database!")
                    return self.build200(req, json.dumps(post, default=str))
                else:
                    return self.build404(req)
            return None

        elif req.resource == "/current-latency":
            avg = self.ls.get_current_average_latency()
            return self.build200(req, json.dumps({"latency": avg}))

        return None

    def process_post_requests(self, req: HTTPMessage):
        if req.resource == "/post":
            try:
                body = json.loads(req.post_data)
                user_id = body.get("userId")
                content = body.get("content")
                if user_id is None or content is None:
                    return self.build200(req, json.dumps({"error": "Missing userId or content"}))
                new_id = self.repo.add_post(user_id, content)
                return self.build201(req, json.dumps({"id": new_id, "userId": user_id, "content": content}))
            except Exception as e:
                return self.build200(req, json.dumps({"error": str(e)}))

        return None

    def build200(self, request, body: str):
        b = body.encode("utf-8")
        return HTTPResponse(200, "Accepted", SERVER_NAME, len(b), request.mime_type, body)

    def build201(self, request, body: str):
        b = body.encode("utf-8")
        return HTTPResponse(201, "Created", SERVER_NAME, len(b), request.mime_type, body)

    def build404(self, request):
        return HTTPResponse(404, "Not Found", SERVER_NAME, 0, request.mime_type, "")

    def send_response(self, request: HTTPMessage, response: HTTPResponse):
        sock = request.socket
        sock.sendall(f"HTTP/1.1 {response.code} {response.status}\r\n".encode())
        sock.sendall(f"Server: {response.server_name} \r\n".encode())
        sock.sendall(f"Content-Length: {response.content_length}\r\n".encode())
        sock.sendall("Connection: close\r\n".encode())
        sock.sendall(f"Content-Type: {response.content_type}\r\n".encode())
        sock.sendall("\r\n".encode())
        if response.body:
            sock.sendall(response.body.encode("utf-8"))


if __name__ == "__main__":
    server = WebServer()
    try:
        server.start(PORT)
    except KeyboardInterrupt:
        server.stop()