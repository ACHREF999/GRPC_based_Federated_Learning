"""Journal: an append-only event log for the coordinator and participants, stored in SQLite."""

import logging
import os
import sqlite3
import threading
import time
from concurrent import futures

import grpc
from google.protobuf import json_format

import journal_pb2 as jpb
import journal_pb2_grpc as jpbg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger()

PORT = int(os.environ.get("JOURNAL_PORT", 50053))
DB_PATH = os.environ.get("JOURNAL_DB", "journal.db")
COORDINATOR_SECRET = os.environ.get("JOURNAL_SECRET", "journal-dev")
PARTICIPANT_SECRET = os.environ.get("JOIN_SECRET", "OKOK")

COORDINATOR = "coordinator"
COORDINATOR_KINDS = {"registered", "job_started", "update_accepted", "round_completed", "dropped", "job_ended"}
PARTICIPANT_KINDS = {"registered", "update_sent"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    time_ms         INTEGER NOT NULL,
    source          TEXT NOT NULL,
    idempotency_key TEXT,
    kind            TEXT NOT NULL,
    job_id          TEXT NOT NULL,
    participant_id  TEXT NOT NULL,
    event           BLOB NOT NULL,   -- serialized journal.Event: what Read returns
    event_json      TEXT NOT NULL    -- the same event, for people reading the database
);
CREATE UNIQUE INDEX IF NOT EXISTS events_key ON events(source, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
"""


class Journal(jpbg.JournalServicer):
    def __init__(self, db_path=DB_PATH, coordinator_secret=COORDINATOR_SECRET,
                 participant_secret=PARTICIPANT_SECRET):
        if coordinator_secret == participant_secret:
            raise ValueError("JOURNAL_SECRET must differ from JOIN_SECRET, "
                             "or any participant could write as the coordinator")
        self.coordinator_secret = coordinator_secret
        self.participant_secret = participant_secret
        self.lock = threading.Lock()
        self.db = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")    # an acknowledged Append survives power loss
        self.db.executescript(SCHEMA)

    def Append(self, req, context):
        kind = req.event.WhichOneof("kind")
        if req.secret == self.coordinator_secret:
            if req.source != COORDINATOR or kind not in COORDINATOR_KINDS:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"coordinator cannot append '{kind}'")
        elif req.secret == self.participant_secret:
            if req.source in ("", COORDINATOR) or req.event.participant_id != req.source:
                context.abort(grpc.StatusCode.PERMISSION_DENIED,
                              "participants can only append events about themselves")
            if kind not in PARTICIPANT_KINDS:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"participants cannot append '{kind}'")
        else:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "wrong secret")

        key = req.idempotency_key or None
        with self.lock:
            if key is not None:
                row = self.db.execute("SELECT seq FROM events WHERE source = ? AND idempotency_key = ?",
                                      (req.source, key)).fetchone()
                if row:
                    return jpb.AppendReply(seq=row[0], duplicate=True)
            cursor = self.db.execute(
                "INSERT INTO events (time_ms, source, idempotency_key, kind, job_id, participant_id,"
                " event, event_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (int(time.time() * 1000), req.source, key, kind, req.event.job_id,
                 req.event.participant_id, req.event.SerializeToString(),
                 json_format.MessageToJson(req.event, indent=None)))
            seq = cursor.lastrowid
        log.info("#%d %s %s job=%s participant=%s", seq, req.source, kind,
                 req.event.job_id or "-", req.event.participant_id or "-")
        return jpb.AppendReply(seq=seq)

    def Read(self, req, context):
        if req.secret not in (self.coordinator_secret, self.participant_secret):
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "wrong secret")
        query = "SELECT seq, time_ms, source, event FROM events WHERE seq >= ?"
        args = [req.from_seq]
        for column in ("source", "job_id", "participant_id"):
            if getattr(req, column):
                query += f" AND {column} = ?"
                args.append(getattr(req, column))
        with self.lock:
            rows = self.db.execute(query + " ORDER BY seq", args).fetchall()
        for seq, time_ms, source, event in rows:
            yield jpb.Entry(seq=seq, time_ms=time_ms, source=source, event=jpb.Event.FromString(event))


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    jpbg.add_JournalServicer_to_server(Journal(), server)
    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    if COORDINATOR_SECRET == "journal-dev":
        log.warning("JOURNAL_SECRET is not set: using the development default")
    log.info("journal listening on port %d, database %s", PORT, os.path.abspath(DB_PATH))
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
