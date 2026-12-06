read -r -p 'Bootstrap servers: ' KAFKA_BOOTSTRAP_SERVERS
read -r -p 'Username: ' KAFKA_USERNAME
read -r -s -p 'Password: ' KAFKA_PASSWORD
printf '\n'
read -r -p 'Input topic: ' KAFKA_INPUT_TOPIC
read -r -p 'Output topic: ' KAFKA_OUTPUT_TOPIC
read -r -p 'Consumer group prefix: ' KAFKA_GROUP_PREFIX

export KAFKA_BOOTSTRAP_SERVERS KAFKA_USERNAME KAFKA_PASSWORD
export KAFKA_INPUT_TOPIC KAFKA_OUTPUT_TOPIC KAFKA_GROUP_PREFIX
export KAFKA_CA_LOCATION=/workspace/certs/cluster-ca.crt
