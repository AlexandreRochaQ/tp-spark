# Exercice 1 : création du topic weather_stream + envoi d'un message
# python ex01_hello_kafka.py

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from common import KAFKA_SERVERS, create_producer

TOPIC = "weather_stream"

# 1. Création du topic
admin = KafkaAdminClient(bootstrap_servers=KAFKA_SERVERS)
try:
    admin.create_topics([NewTopic(name=TOPIC, num_partitions=3, replication_factor=1)])
    print(f"Topic '{TOPIC}' créé")
except TopicAlreadyExistsError:
    print(f"Topic '{TOPIC}' existe déjà")
admin.close()

# 2. Envoi d'un message statique
producer = create_producer()
message = {"msg": "Hello Kafka"}
producer.send(TOPIC, value=message)
producer.flush()
print(f"Message envoyé dans '{TOPIC}' : {message}")

""" résultats :
Message envoyé dans 'weather_stream' : {'msg': 'Hello Kafka'} """