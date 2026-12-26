"""Publishes one message per usage row to an ActiveMQ queue. Best effort: a broker outage never slows or fails a request."""
import json, logging
from concurrent.futures import ThreadPoolExecutor

import stomp

log = logging.getLogger("llm_bridge")
QUEUE = "/queue/llm.usage"


class UsagePublisher:
    def __init__(self, host, port=61613, user="admin", password="admin", max_backlog=1000):
        self.conn = stomp.Connection12([(host, port)], reconnect_attempts_max=1, timeout=5)
        self.login = (user, password)
        self.pool = ThreadPoolExecutor(1)  # one thread owns the connection
        self.max_backlog, self.dropped = max_backlog, 0

    def publish(self, event: dict):
        if self.pool._work_queue.qsize() >= self.max_backlog:
            self.dropped += 1
            return
        self.pool.submit(self._send, json.dumps(event))

    def _send(self, body):
        try:
            if not self.conn.is_connected():
                self.conn.connect(*self.login, wait=True)
            self.conn.send(QUEUE, body, content_type="application/json", headers={"persistent": "true"})
        except Exception as e:  # stomp raises several unrelated types
            self.dropped += 1
            log.warning("usage event lost: %s", type(e).__name__)

    def close(self):
        self.pool.shutdown(wait=True)
        if self.conn.is_connected():
            self.conn.disconnect()
