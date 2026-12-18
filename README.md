# Multi-Node Big Data Lab Cluster: Hadoop 3.5, Spark on YARN & Kafka KRaft

End-to-end provisioning, operational testing, and benchmarking of a multi-node Ubuntu Big Data lab cluster covering **Apache Hadoop 3.5.0 (HDFS + YARN)**, **Apache Spark 4.3.0 on YARN**, and **Apache Kafka 3.9.0 in KRaft mode (no ZooKeeper)**.

---

## Architecture Overview

| Stack Component | Topology | Key Configuration & Verification |
|---|---|---|
| **Hadoop 3.5.0 (HDFS & YARN)** | 18 Ubuntu Nodes (`192.168.110.201` Master + `.202–.218` Workers, `.219` Standby) | Automated Bash provisioning, static Netplan, passwordless SSH (`ed25519`), Java 17 pinning, LAN firewall rules, `dfs.replication=3`, 10 GB block verification & DataNode failure recovery |
| **Apache Spark 4.3.0 on YARN** | Master Driver (`.201`) + Distributed YARN Executors (`.202–.219`) | Distributed PySpark execution (`--master yarn`), worker hostname verification, 10 GB WordCount benchmark vs Hadoop MapReduce, and `MEMORY_AND_DISK_SER` in-memory caching speedup |
| **Apache Kafka 3.9.0 (KRaft)** | 3 Peer Worker Nodes (`192.168.110.202`, `.203`, `.209`) | ZooKeeper-free KRaft quorum (`broker,controller`), 3 partitions, `replication-factor=3`, `min.insync.replicas=2`, Consumer Group load balancing (`LAG=0`), automatic leader failover & ISR auto-recovery |

---

## Repository Structure

```text
bigdata-lab-cluster/
├── hadoop-cluster/             # 18-node provisioning scripts (0..13-*.sh), hostmap.csv, inventory, & HDFS recovery screenshots
├── spark-on-yarn/              # Spark 4.3.0 on YARN distributed execution & 10 GB in-memory cache benchmark guide
├── kafka-kraft/                # 3-node Kafka 3.9.0 KRaft setup, server.properties configs, & 8 terminal verification screenshots
├── .gitignore
└── .gitattributes
```

---

## Highlights & Verified Experiments

### 1. Automated 18-Node Hadoop Cluster Provisioning (`hadoop-cluster/`)
- **Scripts (`0-bootstrap-init.sh` → `13-tugas4-verifikasi-log.sh`):** Interactive bootstrap (no hardcoded passwords), static IP assignment via Netplan, passwordless SSH distribution, OpenJDK 17 setup, XML configuration (`core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, `mapred-site.xml`), and UFW LAN rules.
- **HDFS Fault Tolerance & 10 GB Stress Test:** Verified 128 MB block splitting and replication factor 3 via `hdfs fsck`, simulated DataNode outage to confirm under-replicated block detection and automatic re-replication while keeping files readable.

### 2. Distributed Apache Spark on YARN (`spark-on-yarn/`)
- **Multi-Worker Execution:** Verified partition distribution across multiple physical worker hostnames via `spark-submit --master yarn --deploy-mode client` on 10 GB HDFS datasets.
- **Performance Benchmarking:** Compared wall-clock execution time of Spark DAG execution against Hadoop MapReduce WordCount and measured cold HDFS read vs warm executor RAM read using `.persist(StorageLevel.MEMORY_AND_DISK_SER)`.

### 3. 3-Node Apache Kafka KRaft Cluster (`kafka-kraft/`)
- **Zero-ZooKeeper Quorum:** Configured `node.id` `1`, `2`, `3` with node-specific `CONTROLLER` listeners on port `9093` and client `PLAINTEXT` listeners on port `9092`.
- **Load Balancing & Failover:** Verified key-based partitioning and parallel Consumer Group consumption (`LAG = 0` across `.203` and `.209`), then stopped Broker 3 (`.209`) to confirm automatic Leader election (`ISR: 1,2`) with uninterrupted message delivery and full ISR auto-recovery (`1,2,3`) upon restart.

---

## Security & Portability Notes

- All IP addresses belong to a private classroom LAN subnet (`192.168.110.0/24`).
- No passwords, private SSH keys, or personal credentials are stored in this repository (`1-provision-network.sh` prompts interactively via `LAB_PASSWORD` during initial one-time SSH key bootstrap).
