"""`python -m console.consumer`: ActiveMQ queue -> MongoDB + Elasticsearch. A message is acked only after both writes."""
import json, logging, os, threading

import stomp

from llm_bridge.events import QUEUE
from . import sinks

log = logging.getLogger("console")


class Listener(stomp.ConnectionListener):
    def __init__(self, conn, coll, es):
        self.conn, self.coll, self.es = conn, coll, es
        self.lost = threading.Event()

    def on_message(self, frame):
        try:
            sinks.save(json.loads(frame.body), self.coll, self.es)
        except (ValueError, KeyError):
            log.error("dropping malformed event")
        except Exception as e:  # store is down: hand the message back to the broker
            log.error("save failed: %s", type(e).__name__)
            self.conn.nack(frame.headers["ack"])
            return
        self.conn.ack(frame.headers["ack"])

    def on_disconnected(self):
        self.lost.set()


def main(env=os.environ):
    coll, es = sinks.mongo(env), sinks.elastic(env)
    sinks.ensure_index(es)
    conn = stomp.Connection12([(env.get("ACTIVEMQ_HOST", "localhost"), int(env.get("ACTIVEMQ_PORT", "61613")))])
    listener = Listener(conn, coll, es)
    conn.set_listener("", listener)
    conn.connect(env.get("ACTIVEMQ_USER", "admin"), env.get("ACTIVEMQ_PASSWORD", "admin"), wait=True)
    conn.subscribe(QUEUE, id="1", ack="client-individual")
    listener.lost.wait()  # exit on disconnect and let the supervisor restart us


if __name__ == "__main__":
    main()
