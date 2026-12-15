"""TCP handoff fixture that keeps the client address fixed during takeover."""

from contextlib import contextmanager, suppress
import select
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import threading


class _Handler(BaseRequestHandler):
    def handle(self):
        route = self.server
        with route.lock:
            if route.target is None:
                return
            try:
                upstream = socket.create_connection(route.target, timeout=5)
            except OSError:
                return
            peers = (self.request, upstream)
            route.sessions.add(peers)
        try:
            with upstream:
                while True:
                    for source in select.select(peers, [], [])[0]:
                        data = source.recv(8192)
                        if not data:
                            return
                        dest = upstream if source is self.request else self.request
                        dest.sendall(data)
        except OSError:
            # Withdrawal interrupts both directions of existing tunnels.
            pass
        finally:
            with route.lock:
                route.sessions.discard(peers)


class _Route(ThreadingTCPServer):
    daemon_threads = True

    def __init__(self):
        self.sessions = set()
        self.lock = threading.Lock()
        self.target = None
        super().__init__(("127.0.0.1", 0), _Handler)

    def publish(self, target):
        with self.lock:
            assert self.target is None
            self.target = target

    def withdraw(self):
        with self.lock:
            self.target = None
            for downstream, upstream in self.sessions:
                for peer in (downstream, upstream):
                    with suppress(OSError):
                        peer.shutdown(socket.SHUT_RDWR)


@contextmanager
def router():
    with _Route() as route:
        runner = threading.Thread(target=route.serve_forever, daemon=True)
        runner.start()
        try:
            yield route
        finally:
            route.withdraw()
            route.shutdown()
            runner.join()
