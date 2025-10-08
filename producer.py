import json
import uuid

from confluent_kafka import Producer
producer_config = {"bootstrap.servers": "localhost:9092"}
producer = Producer(producer_config)
def delivery_report(err, msg):
    if err:
        print(f"delivery failed : {err} ")
    else:
        print(f"delivery succeeded {msg.value().decode("utf-8")} ")
        print(f"dir{msg}")
        print(f"topic{msg.topic()} , partition{msg.partition()} , offset{msg.offset()}")

order  = {
    "order_id": str(uuid.uuid4()),
     "user" : "chandan",
    "item" : "protein",
    "quantity" : 2,

}

#  order is in dictionary we will  convert this data type in to json string



value = json.dumps(order).encode("utf-8")


producer.produce(
    "order",
    value= value,
      callback =  delivery_report
      )

producer.flush()
