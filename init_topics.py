from confluent_kafka.admin import AdminClient, NewTopic
admin = AdminClient({'bootstrap.servers': 'kafka:9092'})
existing = admin.list_topics(timeout=20).topics
for name in ('coldchain.sensors', 'coldchain.doors'):
    if name not in existing:
        admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1, config={'retention.ms':'86400000'})])[name].result()
    print(name, 'ready')
