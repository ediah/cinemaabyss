from confluent_kafka import Producer, Consumer, KafkaException, KafkaError
from datetime import datetime
import flask
import json
import os

SERVER = os.environ['KAFKA_BROKERS']
GROUP = "mygroup"

app = flask.Flask(__name__)

producer = Producer({
    "bootstrap.servers": SERVER,
    "group.id": GROUP,
    "auto.offset.reset": "earliest"
})

def send_message(topic, data):
    producer.produce(topic, value=json.dumps(data))
    producer.flush()

def read_message(topic):
    consumer = Consumer({
        'bootstrap.servers': SERVER, 
        'group.id': GROUP,
        'auto.offset.reset': 'earliest'
    })

    consumer.subscribe([topic])
    msg = consumer.poll(timeout=10.0)
    consumer.close()

    if msg is None:
        return {"error": "Somebody stole the message"}, 500

    if (err := msg.error()) is not None:
        if err.code() == KafkaError._PARTITION_EOF:
            return {"error": "Somebody stole the message"}, 500
        else:
            return {"error": "Kafka exception: " + str(err)}, 500

    value = msg.value()
    assert value is not None
    payload = json.loads(value.decode('utf-8'))
    print(payload)

    event = {"id": "foo", "type": msg.topic(), "timestamp": datetime.now().isoformat(timespec="seconds"), "payload": payload}
    response = {"status": "success", "partition": msg.partition(), "offset": msg.offset(), "event": event}, 201

    return response


@app.get("/api/events/health")
def health():
    return {"status": True}, 200

@app.post("/api/events/movie")
def movie():
    payload = flask.request.get_json()
    movie_id = payload.get("movie_id")
    title = payload.get("title")
    action = payload.get("action")

    if movie_id is None or title is None or action is None:
        return {"error": "Invalid request"}, 400

    send_message('movie-events', payload)
    response = read_message('movie-events')

    return response

@app.post("/api/events/user")
def user():
    payload = flask.request.get_json()
    user_id = payload.get("user_id")
    action = payload.get("action")
    timestamp = payload.get("timestamp")

    if user_id is None or timestamp is None or action is None:
        return {"error": "Invalid request"}, 400

    send_message('user-events', payload)
    response = read_message('user-events')

    return response

@app.post("/api/events/payment")
def payment():
    payload = flask.request.get_json()
    payment_id = payload.get("payment_id")
    user_id = payload.get("user_id")
    amount = payload.get("amount")
    status = payload.get("status")
    timestamp = payload.get("timestamp")

    if payment_id is None or user_id is None or timestamp is None or amount is None or status is None:
        return {"error": "Invalid request"}, 400

    send_message('payment-events', payload)
    response = read_message('payment-events')

    return response

if __name__ == "__main__":
    app.run()
