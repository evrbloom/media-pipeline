import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapter import mq_manager as mq_module
from adapter.db_operator import DbOperator
from adapter.mq_manager import MqManager, NackError, UnroutableError
from infofetcher import MyAppError, VideoInfoFetcher
from modules.infos import ChannelInfo
from modules.pipeline_types import (
    DatabaseError,
    DeliveryAction,
    InvalidStateTransitionError,
    MessagePublishError,
    PreconditionError,
    RateLimiterUnavailableError,
    RecordNotFoundError,
    TaskOutcome,
    UncertainSideEffectError,
    VideoStatus,
)
from project.template_mq_consumer import MqConsumerTemplate
from utils.logger import setup_logger


class FakeChannel:
    """Offline Fake Pika channel for unit testing without RabbitMQ."""

    def __init__(self, *, publish_error=None):
        self.is_open = True
        self.confirmed = False
        self.declared_queues = []
        self.published = []
        self.acked = []
        self.nacked = []
        self.qos_calls = []
        self.consume_calls = []
        self.publish_error = publish_error
        self.touch_threads = []

    def confirm_delivery(self):
        self.confirmed = True

    def queue_declare(self, **kwargs):
        self.declared_queues.append(kwargs)

    def basic_qos(self, **kwargs):
        self.qos_calls.append(kwargs)

    def basic_consume(self, **kwargs):
        self.consume_calls.append(kwargs)

    def basic_publish(self, exchange, routing_key, body, properties=None, mandatory=False):
        self.touch_threads.append(threading.get_ident())
        if self.publish_error is not None:
            raise self.publish_error
        self.published.append(
            {
                "exchange": exchange,
                "routing_key": routing_key,
                "body": json.loads(body),
                "properties": properties,
                "mandatory": mandatory,
            }
        )

    def basic_ack(self, delivery_tag):
        self.touch_threads.append(threading.get_ident())
        self.acked.append(delivery_tag)

    def basic_nack(self, delivery_tag, requeue=False):
        self.touch_threads.append(threading.get_ident())
        self.nacked.append((delivery_tag, requeue))

    def start_consuming(self):
        pass


class FakeConnection:
    """Offline Fake Pika connection that records threadsafe callbacks."""

    def __init__(self, channel):
        self._channel = channel
        self.is_open = True
        self.callbacks = []
        self.callback_lock = threading.Lock()
        self.closed = False

    def channel(self):
        return self._channel

    def add_callback_threadsafe(self, callback):
        if not self.is_open:
            raise RuntimeError("Connection is closed")
        with self.callback_lock:
            self.callbacks.append(callback)

    def drain_callbacks(self):
        with self.callback_lock:
            pending = list(self.callbacks)
            self.callbacks.clear()
        for cb in pending:
            cb()

    def close(self):
        self.is_open = False
        self.closed = True


class FakeDbCursor:
    """Offline Fake psycopg2 cursor backed by an in-memory video_info table."""

    def __init__(self, state):
        self.state = state
        self.rowcount = 0
        self.description = []
        self._fetchone_result = None
        self.closed = False

    def execute(self, query, params=None):
        if self.state.get("raise_on_execute"):
            raise RuntimeError(self.state["raise_on_execute"])

        normalized = " ".join(query.split())
        rows = self.state["rows"]

        if normalized.startswith("SELECT * FROM video_info WHERE id = %s"):
            vid = params[0]
            row = rows.get(vid)
            if row is None:
                self._fetchone_result = None
                self.description = []
            else:
                keys = list(row.keys())
                self.description = [(k,) for k in keys]
                self._fetchone_result = tuple(row[k] for k in keys)
            self.rowcount = 1 if row is not None else 0
            return

        if normalized.startswith("SELECT status FROM video_info WHERE id = %s"):
            vid = params[0]
            row = rows.get(vid)
            self._fetchone_result = (row["status"],) if row is not None else None
            self.rowcount = 1 if row is not None else 0
            return

        if normalized.startswith("INSERT INTO video_info"):
            vid = params["id"]
            if vid in rows:
                self.rowcount = 0
            else:
                rows[vid] = dict(params)
                self.rowcount = 1
            return

        if normalized.startswith("INSERT INTO channel_info"):
            cid = params["channel_id"]
            channels = self.state["channels"]
            if cid in channels:
                self.rowcount = 0
            else:
                channels[cid] = dict(params)
                self.rowcount = 1
            return

        if normalized.startswith("UPDATE video_info SET status = %s, platform_video_id = %s"):
            target_status, platform_id, vid, required_status = params
            row = rows.get(vid)
            if row is not None and row["status"] == required_status:
                row["status"] = target_status
                row["platform_video_id"] = platform_id
                row["last_error"] = None
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if (
            normalized.startswith("UPDATE video_info SET title_zh = %s")
            and "status = ANY" in normalized
        ):
            title_zh, desc_zh, title_bili, desc_bili, local_path, target_status, vid, allowed = (
                params
            )
            row = rows.get(vid)
            if row is not None and row["status"] in allowed:
                row["title_zh"] = title_zh
                row["description_zh"] = desc_zh
                row["title_bili"] = title_bili
                row["description_bili"] = desc_bili
                row["local_path"] = local_path
                row["status"] = target_status
                row["last_error"] = None
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if normalized.startswith("UPDATE video_info SET title_zh = %s"):
            title_zh, desc_zh, title_bili, desc_bili, local_path, vid = params
            row = rows.get(vid)
            if row is not None:
                row["title_zh"] = title_zh
                row["description_zh"] = desc_zh
                row["title_bili"] = title_bili
                row["description_bili"] = desc_bili
                row["local_path"] = local_path
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if "WHERE id = %s AND status = ANY(%s)" in normalized:
            target_status, last_error, vid, allowed = params
            row = rows.get(vid)
            if row is not None and row["status"] in allowed:
                row["status"] = target_status
                row["last_error"] = last_error
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if "WHERE id = %s AND status <> ALL(%s)" in normalized:
            target_status, last_error, vid, excluded = params
            row = rows.get(vid)
            if row is not None and row["status"] not in excluded:
                row["status"] = target_status
                row["last_error"] = last_error
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if "WHERE id = %s AND status = %s" in normalized:
            target_status, vid, required_status = params
            row = rows.get(vid)
            if row is not None and row["status"] == required_status:
                row["status"] = target_status
                row["last_error"] = None
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        if normalized.startswith("UPDATE video_info SET status = %s, last_error = %s"):
            target_status, last_error, vid = params
            row = rows.get(vid)
            if row is not None:
                row["status"] = target_status
                row["last_error"] = last_error
                self.rowcount = 1
            else:
                self.rowcount = 0
            return

        raise AssertionError(f"Unexpected SQL in FakeDbCursor: {normalized}")

    def fetchone(self):
        return self._fetchone_result

    def close(self):
        self.closed = True


class FakeDbConnection:
    """Offline Fake psycopg2 connection."""

    def __init__(self, state):
        self.state = state
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self.cursors = []

    def cursor(self):
        cur = FakeDbCursor(self.state)
        self.cursors.append(cur)
        return cur

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class DummyConsumer(MqConsumerTemplate):
    """Test consumer backed by pluggable handlers."""

    def __init__(self, handler=None, after_handler=None, **kwargs):
        self.handler = handler or (lambda msg: True)
        self.after_handler = after_handler or (lambda msg: ("next_q", msg))
        self.do_work_calls = []
        super().__init__(
            consume_queue="work_q",
            dead_queue="dead_q",
            retry_field="work_retries",
            retry_queue="work_q.retry",
            manual_review_queue="manual_review_q",
            **kwargs,
        )

    def do_work(self, video_message):
        self.do_work_calls.append((video_message.get("id"), threading.get_ident()))
        return self.handler(video_message)

    def after_success_process(self, video_message):
        return self.after_handler(video_message)


@pytest.mark.parametrize(("retries", "queue"), [(0, "work_q.retry"), (2, "dead_q")])
def test_failed_retry_or_dead_letter_publish_requeues_before_ack(retries, queue):
    events = []

    class ConfirmationChannel(FakeChannel):
        def basic_publish(self, *args, **kwargs):
            assert self.confirmed
            events.append("publish")
            super().basic_publish(*args, **kwargs)
            events.append("broker_confirmed")

        def basic_ack(self, *args, **kwargs):
            events.append("ack")
            super().basic_ack(*args, **kwargs)

    channel = ConfirmationChannel(publish_error=MessagePublishError("synthetic broker nack"))
    MqManager.configure_channel(channel)
    worker = DummyConsumer(handler=lambda msg: False, max_attempts=3)
    worker.channel = channel
    worker.connection = FakeConnection(channel)
    raw_message = json.dumps({"id": "example_001", "work_retries": retries})

    action = worker.process_raw_message(raw_message)
    worker.finalize_delivery(1, action)
    assert channel.nacked == [(1, True)]
    assert channel.acked == [] and channel.published == []
    assert events == ["publish"]

    channel.publish_error = None
    replay = worker.process_raw_message(raw_message)
    worker.finalize_delivery(2, replay)
    assert channel.acked == [2]
    assert events == ["publish", "publish", "broker_confirmed", "ack"]
    assert channel.published[0]["routing_key"] == queue
    assert channel.published[0]["body"]["work_retries"] == retries + 1


def test_retry_count_exact_three_attempts_and_dead_letter():
    consumer = DummyConsumer(handler=lambda msg: False, max_attempts=3)

    # Attempt 1 (retries=0 -> retries=1 in retry_queue, declare=False)
    action1 = consumer.process_raw_message(json.dumps({"id": "vid_1", "work_retries": 0}))
    assert action1.ack is True
    assert action1.publish_queue == "work_q.retry"
    assert action1.publish_declare is False
    assert action1.publish_message["work_retries"] == 1
    assert action1.publish_message["last_error"]["attempt"] == 1

    # Attempt 2 (retries=1 -> retries=2 in retry_queue, declare=False)
    action2 = consumer.process_raw_message(json.dumps(action1.publish_message))
    assert action2.ack is True
    assert action2.publish_queue == "work_q.retry"
    assert action2.publish_declare is False
    assert action2.publish_message["work_retries"] == 2
    assert action2.publish_message["last_error"]["attempt"] == 2

    # Attempt 3 (retries=2 -> retries=3 >= 3 -> dead_queue, declare=True)
    action3 = consumer.process_raw_message(json.dumps(action2.publish_message))
    assert action3.ack is True
    assert action3.publish_queue == "dead_q"
    assert action3.publish_declare is True
    assert action3.publish_message["work_retries"] == 3
    assert action3.publish_message["last_error"]["attempt"] == 3
    assert len(consumer.do_work_calls) == 3

    # Already exhausted message (retries=3) skips do_work and goes straight to dead_queue
    action4 = consumer.process_raw_message(json.dumps({"id": "vid_1", "work_retries": 3}))
    assert action4.ack is True
    assert action4.publish_queue == "dead_q"
    assert len(consumer.do_work_calls) == 3


def test_publish_confirmation_failure_never_acks_original_message():
    channel = FakeChannel(publish_error=MessagePublishError("nack from broker"))
    conn = FakeConnection(channel)
    consumer = DummyConsumer()
    consumer.connection = conn
    consumer.channel = channel

    action = DeliveryAction(
        ack=True,
        publish_queue="next_q",
        publish_message={"id": "vid_pub_fail"},
        outcome=TaskOutcome.SUCCESS,
        video_id="vid_pub_fail",
        attempt=1,
    )
    consumer.finalize_delivery(delivery_tag=42, action=action)

    assert channel.acked == []
    assert channel.nacked == [(42, True)]


def test_bad_messages_and_exceptions_isolated_worker_keeps_processing():
    seen_ok = []

    def handler(msg):
        if msg["id"] == "boom":
            raise RuntimeError("unexpected boom")
        if msg["id"] == "uncertain":
            raise UncertainSideEffectError("upload crashed mid-flight")
        if msg["id"] == "precond":
            raise PreconditionError("missing local mp4")
        seen_ok.append(msg["id"])
        return True

    channel = FakeChannel()
    conn = FakeConnection(channel)
    consumer = DummyConsumer(handler=handler, max_attempts=3)
    consumer.connection = conn
    consumer.channel = channel

    bad_payloads = [
        b"{not-json",
        b'["array-not-object"]',
        json.dumps({"work_retries": 0}).encode(),
        json.dumps({"id": "v_bool", "work_retries": True}).encode(),
        json.dumps({"id": "v_neg", "work_retries": -1}).encode(),
        json.dumps({"id": "v_str", "work_retries": "abc"}).encode(),
        json.dumps({"id": "v_null", "work_retries": None}).encode(),
        json.dumps({"id": "boom", "work_retries": 0}).encode(),
        json.dumps({"id": "uncertain", "work_retries": 0}).encode(),
        json.dumps({"id": "precond", "work_retries": 0}).encode(),
        json.dumps({"id": "healthy_video", "work_retries": 0}).encode(),
    ]

    futures = [
        consumer.on_message(tag, payload) for tag, payload in enumerate(bad_payloads, start=1)
    ]
    for fut in futures:
        fut.result(timeout=5)
    conn.drain_callbacks()

    assert seen_ok == ["healthy_video"]
    assert len(channel.acked) == len(bad_payloads)
    assert channel.nacked == []
    routing_keys = [item["routing_key"] for item in channel.published]
    assert routing_keys.count("dead_q") == 8  # 7 malformed + 1 precondition failure
    assert "work_q.retry" in routing_keys  # boom
    assert "manual_review_q" in routing_keys  # uncertain
    assert routing_keys[-1] == "next_q"  # healthy_video
    consumer._executor.shutdown(wait=True)


def test_pika_threadsafe_dispatch_and_midflight_disconnect():
    worker_threads = []
    main_thread_id = threading.get_ident()

    def handler(msg):
        tid = threading.get_ident()
        worker_threads.append(tid)
        assert tid not in consumer.channel.touch_threads
        return True

    channel = FakeChannel()
    conn = FakeConnection(channel)
    executor = ThreadPoolExecutor(max_workers=1)
    consumer = DummyConsumer(handler=handler, executor=executor)
    consumer.connection = conn
    consumer.channel = channel

    fut = consumer.on_message(7, json.dumps({"id": "vid_thread", "work_retries": 0}).encode())
    fut.result(timeout=5)

    # Worker thread never touched channel directly
    assert len(worker_threads) == 1
    assert worker_threads[0] != main_thread_id
    assert channel.touch_threads == []

    # Main/connection thread drains callback and performs publish + ack
    conn.drain_callbacks()
    assert channel.touch_threads == [main_thread_id, main_thread_id]
    assert channel.acked == [7]

    # Connection closing mid-flight does not crash worker or raise
    conn.close()
    fut2 = consumer.on_message(8, json.dumps({"id": "vid_closed", "work_retries": 0}).encode())
    action2 = fut2.result(timeout=5)
    assert action2.outcome == TaskOutcome.SUCCESS
    consumer.finalize_delivery(8, action2)
    assert channel.acked == [7]
    executor.shutdown(wait=True)


def test_db_operator_raises_and_enforces_monotonic_transitions(monkeypatch):
    state = {
        "rows": {
            "v1": {
                "id": "v1",
                "url": "https://www.youtube.com/watch?v=v1",
                "title": "Test Title",
                "description": "Desc",
                "status": VideoStatus.FETCHED.value,
                "uploader": "ch",
                "uploader_id": "cid",
                "channel": "ch",
                "channel_id": "cid",
                "duration": 10,
                "duration_string": "0:10",
                "view_count": 1,
                "playlist": "pl",
                "playlist_id": "pid",
                "playlist_title": "pl",
                "playlist_index": 1,
                "last_playlist_index": 1,
            }
        },
        "channels": {},
        "raise_on_execute": None,
    }
    created_conns = []

    def fake_conn_db():
        conn = FakeDbConnection(state)
        created_conns.append(conn)
        return conn.cursor(), conn

    monkeypatch.setattr(DbOperator, "conn_db", staticmethod(fake_conn_db))

    # Atomic translation save moves fetched -> translated
    DbOperator.save_translation_result(
        "v1", "中文标题", "中文简介", "[ch]中文标题", "desc", "/data/ch/v1"
    )
    assert state["rows"]["v1"]["status"] == VideoStatus.TRANSLATED.value
    assert created_conns[-1].committed is True
    assert created_conns[-1].closed is True

    # Monotonic download transition translated -> downloaded
    DbOperator.mark_video_downloaded("v1")
    assert state["rows"]["v1"]["status"] == VideoStatus.DOWNLOADED.value

    # Cannot regress downloaded -> translated
    with pytest.raises(InvalidStateTransitionError):
        DbOperator.save_translation_result("v1", "x", "y", "z", "w", "/data/ch/v1")
    assert created_conns[-1].rolled_back is True
    assert created_conns[-1].closed is True

    # Claim upload intent CAS: downloaded -> uploading
    assert DbOperator.claim_upload_intent("v1") == VideoStatus.UPLOADING.value
    # Re-claiming while already uploading returns current state 'uploading'
    assert DbOperator.claim_upload_intent("v1") == VideoStatus.UPLOADING.value

    # Mark upload uncertain then verify mark_video_failed cannot overwrite upload_uncertain
    DbOperator.mark_upload_uncertain("v1", "biliup timed out")
    assert state["rows"]["v1"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    with pytest.raises(InvalidStateTransitionError):
        DbOperator.mark_video_failed("v1", "should not overwrite")

    # Missing record raises RecordNotFoundError
    with pytest.raises(RecordNotFoundError):
        DbOperator.claim_upload_intent("missing_id")

    # DB execution failure rolls back, closes connection, and raises DatabaseError
    state["raise_on_execute"] = "connection reset by peer"
    with pytest.raises(DatabaseError):
        DbOperator.query_video_info_by_id("v1")
    assert created_conns[-1].closed is True

    # In consumer, DB failure prevents downstream publish and blocks ACK
    def db_fail_after(msg):
        DbOperator.mark_video_downloaded("v1")
        return ("video_to_upload", msg)

    channel = FakeChannel()
    conn = FakeConnection(channel)
    consumer = DummyConsumer(handler=lambda msg: True, after_handler=db_fail_after, max_attempts=3)
    consumer.connection = conn
    consumer.channel = channel
    action = consumer.process_raw_message(json.dumps({"id": "v1", "work_retries": 0}))
    assert action.outcome == TaskOutcome.RETRYABLE_FAILURE
    assert action.publish_queue == "work_q.retry"
    assert action.error_type == "DatabaseError"


def test_mq_manager_topology_confirm_and_connect_failure(monkeypatch):
    channel = FakeChannel()
    MqManager.configure_channel(channel)
    assert channel.confirmed is True

    MqManager.declare_retry_queue(
        channel,
        "video_to_translate.retry",
        "video_to_translate",
        ttl_ms=5000,
        quorum=True,
    )
    declared = channel.declared_queues[-1]
    assert declared["queue"] == "video_to_translate.retry"
    assert declared["durable"] is True
    assert declared["arguments"] == {
        "x-message-ttl": 5000,
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "video_to_translate",
        "x-queue-type": "quorum",
        "x-dead-letter-strategy": "at-least-once",
        "x-overflow": "reject-publish",
    }

    MqManager.push_message_to_channel(
        channel, "video_to_translate.retry", {"id": "v1"}, declare=False
    )
    assert len(channel.published) == 1
    assert channel.published[0]["mandatory"] is True
    assert channel.published[0]["properties"].delivery_mode == 2

    # UnroutableError / NackError wrapped as MessagePublishError
    bad_channel = FakeChannel(publish_error=UnroutableError("no route"))
    with pytest.raises(MessagePublishError):
        MqManager.push_message_to_channel(bad_channel, "missing_q", {"id": "v1"}, declare=False)

    nack_channel = FakeChannel(publish_error=NackError("broker nack"))
    with pytest.raises(MessagePublishError):
        MqManager.push_message_to_channel(nack_channel, "missing_q", {"id": "v1"}, declare=False)

    # connect_rabbitmq raises instead of returning None when pika connection keeps failing
    class FakeFailingPika:
        @staticmethod
        def PlainCredentials(u, p):
            return (u, p)

        @staticmethod
        def ConnectionParameters(**kwargs):
            return kwargs

        @staticmethod
        def BlockingConnection(params):
            raise mq_module.AMQPConnectionError("refused")

    monkeypatch.setenv("MQ_PASSWORD", "secret")
    monkeypatch.setattr(mq_module, "pika", FakeFailingPika)
    sleep_calls = []
    with pytest.raises(mq_module.AMQPConnectionError):
        MqManager.connect_rabbitmq(max_retries=2, retry_delay=1.5, sleep_fn=sleep_calls.append)
    assert sleep_calls == [1.5]


def test_infofetcher_regressions_and_db_failure_blocks_mq(monkeypatch):
    # load_json_data(None) no longer raises TypeError
    assert VideoInfoFetcher.load_json_data(None) == []
    assert VideoInfoFetcher.load_json_data("{bad") == []

    # download_video_list_info handles None return from SystemInvoker
    fetcher = VideoInfoFetcher(ChannelInfo("@test_ch", "Test Channel"))
    monkeypatch.setattr(
        "infofetcher.SystemInvoker.system_invoke_result", staticmethod(lambda cmd: None)
    )
    with pytest.raises(MyAppError):
        fetcher.download_video_list_info()

    # DB failure in run() aborts before push_to_rabbitmq
    pushed = []
    monkeypatch.setattr(
        DbOperator,
        "insert_channel_info",
        classmethod(lambda cls, info: (_ for _ in ()).throw(DatabaseError("db down"))),
    )
    monkeypatch.setattr(
        VideoInfoFetcher, "push_to_rabbitmq", staticmethod(lambda lst: pushed.append(lst))
    )
    fetcher.run()
    assert isinstance(fetcher.last_error, DatabaseError)
    assert pushed == []


def test_rate_limiter_unavailable_requeues_without_incrementing_retries():
    consumer = DummyConsumer(
        handler=lambda msg: (_ for _ in ()).throw(RateLimiterUnavailableError("redis down")),
        max_attempts=3,
    )
    action = consumer.process_raw_message(json.dumps({"id": "vid_rl", "work_retries": 0}))
    assert action.ack is False
    assert action.requeue is True
    assert action.publish_queue is None


def test_setup_logger_gracefully_handles_unwritable_directory():
    logger = setup_logger(
        name="TestUnwritableLogger",
        log_file="/proc/nonexistent_dir_for_test/test.log",
    )
    assert logger is not None
    logger.info("console fallback works")
