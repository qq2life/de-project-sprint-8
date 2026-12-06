import os
import uuid


def jaas_escape(value):
    return value.replace('\\', '\\\\').replace('"', '\\"')


KAFKA_OPTIONS = {
    'kafka.bootstrap.servers': os.environ['KAFKA_BOOTSTRAP_SERVERS'],
    'kafka.security.protocol': 'SASL_SSL',
    'kafka.sasl.mechanism': 'SCRAM-SHA-512',
    'kafka.sasl.jaas.config': (
        'org.apache.kafka.common.security.scram.ScramLoginModule required '
        f'username="{jaas_escape(os.environ["KAFKA_USERNAME"])}" '
        f'password="{jaas_escape(os.environ["KAFKA_PASSWORD"])}";'
    ),
    'kafka.group.id': os.environ['KAFKA_GROUP_PREFIX'] + str(uuid.uuid4()),
    'kafka.ssl.truststore.location': '/workspace/certs/kafka-truststore.jks',
    'kafka.ssl.truststore.type': 'JKS',
    'kafka.ssl.truststore.password': 'changeit',
}
