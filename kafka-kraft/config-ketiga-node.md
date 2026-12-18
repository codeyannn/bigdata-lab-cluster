# Konfigurasi `server.properties` Tiap Node

Bukti konfigurasi cluster KRaft yang dipakai saat praktikum.

| Node | IP | `node.id` | `advertised.listeners` |
|---|---|---|---|
| Worker 1 | 192.168.110.202 | 1 | `PLAINTEXT://192.168.110.202:9092` |
| Worker 2 | 192.168.110.203 | 2 | `PLAINTEXT://192.168.110.203:9092` |
| Worker 3 | 192.168.110.209 | 3 | `PLAINTEXT://192.168.110.209:9092` |

Cluster ID: `BSWEyAM8RdWuTX1kob8i9Q`

## Node 1 — 192.168.110.202

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@192.168.110.202:9093,2@192.168.110.203:9093,3@192.168.110.209:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://192.168.110.202:9093
advertised.listeners=PLAINTEXT://192.168.110.202:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/home/bigdata2026/kafka-logs
num.partitions=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
default.replication.factor=3
min.insync.replicas=2
```

## Node 2 — 192.168.110.203

```properties
process.roles=broker,controller
node.id=2
controller.quorum.voters=1@192.168.110.202:9093,2@192.168.110.203:9093,3@192.168.110.209:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://192.168.110.203:9093
advertised.listeners=PLAINTEXT://192.168.110.203:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/home/bigdata2026/kafka-logs
num.partitions=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
default.replication.factor=3
min.insync.replicas=2
```

## Node 3 — 192.168.110.209

```properties
process.roles=broker,controller
node.id=3
controller.quorum.voters=1@192.168.110.202:9093,2@192.168.110.203:9093,3@192.168.110.209:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://192.168.110.209:9093
advertised.listeners=PLAINTEXT://192.168.110.209:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/home/bigdata2026/kafka-logs
num.partitions=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
default.replication.factor=3
min.insync.replicas=2
```

> Catatan: alamat `CONTROLLER` **wajib IP spesifik node**, bukan `0.0.0.0`.
> Jika memakai `0.0.0.0`, `kafka-storage.sh format` gagal dengan error
> `advertised.listeners cannot use the nonroutable meta-address 0.0.0.0`.
