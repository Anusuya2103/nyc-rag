import json

import pipeline.stream_producer as producer


def test_producer_publishes_bounded_keyed_events(monkeypatch):
    published = []

    class FakeProducer:
        def __init__(self, **options):
            self.serializer = options["value_serializer"]

        def send(self, topic, event, key):
            published.append((topic, json.loads(self.serializer(event)), key))

        def flush(self, timeout=None):
            return None

        def close(self, timeout=None):
            return None

    monkeypatch.setattr(producer, "KafkaProducer", FakeProducer)
    monkeypatch.setattr(producer, "MAX_EVENTS", 2)
    monkeypatch.setattr(producer, "running", True)
    monkeypatch.setattr(producer.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(producer.time, "sleep", lambda _delay: None)

    producer.run_producer()

    assert len(published) == 2
    assert all(topic == producer.C.STREAM_TOPIC for topic, _, _ in published)
    event_ids = [event["stream_event_id"] for _, event, _ in published]
    assert len(set(event_ids)) == 2
    assert all(key.decode("ascii") == event_id for (_, _, key), event_id in zip(published, event_ids))
    assert all("tpep_pickup_datetime" in event for _, event, _ in published)