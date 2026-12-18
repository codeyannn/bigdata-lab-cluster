# ⚡ Panduan Praktikum & Pembuktian Apache Kafka (Cluster 3 PC Worker Lab)

> **Mata Kuliah:** Big Data Analysis  
> **Lingkungan:** 3 PC Worker Lab — **Tanpa Menyentuh Master `.201`** (`192.168.110.202`, `.203`, `.209`, user `bigdata2026`)  
> **Versi:** Apache Kafka `3.9.0` (KRaft Mode — Tanpa ZooKeeper) | Java `17`  
> **Mode Praktikum:** 100% CLI Console (`kafka-*.sh`) — **Tanpa File `.py`**

Dokumen ini berisi **tahapan siap ketik dari awal instalasi hingga pembuktian cluster** untuk membuktikan 4 hal utama Apache Kafka di depan dosen:
1. **Apache Kafka Cluster (KRaft Mode)** berhasil terpasang dan membentuk quorum aktif di **3 PC Worker**.
2. **Distributed Partitioning & Replication** terbukti: 1 *Topic* terbagi ke 3 *Partition* dengan `replication-factor 3` lintas broker.
3. **Real-Time Streaming & Consumer Group Load Balancing** terbukti: pesan yang dikirim dari Worker 1 langsung diterima Worker 2 & 3 secara paralel.
4. **Fault Tolerance (Auto-Failover)** terbukti: saat 1 broker dimatikan paksa, *Leader* berpindah otomatis dan aliran data tetap berjalan tanpa kehilangan pesan.

> 💡 **Catatan IP Worker:** Contoh di bawah memakai 3 PC Worker (`192.168.110.202`, `.203`, `.209`). Jika kelompok Maul memakai 3 PC Worker lain (misal `.205`, `.206`, `.207`), cukup ganti ketiga IP tersebut di seluruh perintah di bawah.

---

## 📋 Tahap 1 — Instalasi & Konfigurasi Kafka Cluster di 3 PC Worker

### 1.1 — Pastikan Java 17 Aktif & Download Kafka (Cukup dari Worker 1: `.202`)
Jalankan dari terminal **Worker 1 (`192.168.110.202`)**:

```bash
# 1. Pastikan Java 17 sudah terpasang (Kafka 3.9+ membutuhkan Java 17)
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
$JAVA_HOME/bin/java -version

# 2. Download & ekstrak Apache Kafka 3.9.0 ke ~/kafka (tidak butuh sudo)
#    Catatan: versi 3.9.0 sudah dipindah ke archive.apache.org (downloads.apache.org 404)
cd ~
wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
tar -xzf kafka_2.13-3.9.0.tgz
mv kafka_2.13-3.9.0 kafka

# 3. Cek versi binary Kafka
~/kafka/bin/kafka-topics.sh --version
```

### 1.2 — Sebarkan Direktori `~/kafka` ke Worker 2 (`.203`) & Worker 3 (`.209`)
Masih dari **Worker 1 (`.202`)**:

```bash
for ip in 192.168.110.203 192.168.110.209; do
    echo ">>> Menyalin ~/kafka ke $ip ..."
    rsync -az ~/kafka bigdata2026@$ip:~/
done

# Verifikasi Kafka terpasang di ketiga worker
# Node 1 (.202) dicek lokal; node 2 & 3 via SSH
echo -n "192.168.110.202 : "; ~/kafka/bin/kafka-topics.sh --version
for ip in 192.168.110.203 192.168.110.209; do
    echo -n "$ip : "
    ssh -o ConnectTimeout=3 bigdata2026@$ip '~/kafka/bin/kafka-topics.sh --version'
done
```
> ⚠️ Jalankan Tahap 1.2 **sebelum** Tahap 1.3. Jika `~/kafka` dikirim ulang dengan `rsync` setelah config dibuat, `server.properties` di `.203`/`.209` akan tertimpa config `.202` — tulis ulang config Tahap 1.3 jika itu terjadi.
> 📸 **Screenshot 1:** Output pengecekan Java 17 dan versi Kafka `3.9.0` di ketiga PC worker (`.202`, `.203`, `.209`).

---

### 1.3 — Buat Konfigurasi KRaft (`server.properties`) untuk Masing-Masing Worker
Dalam mode **KRaft**, setiap node berperan sebagai `broker,controller` dengan `node.id` unik (`1`, `2`, `3`).

> ⚠️ **Penting:** pada baris `listeners`, alamat `CONTROLLER` **harus IP spesifik node** (mis. `CONTROLLER://192.168.110.202:9093`), **bukan `0.0.0.0`**. Jika memakai `0.0.0.0`, `kafka-storage.sh format` akan gagal dengan error `advertised.listeners cannot use the nonroutable meta-address 0.0.0.0`. Alamat `PLAINTEXT` tetap boleh `0.0.0.0`.

**A. Di Worker 1 (`192.168.110.202`) — `node.id=1`:**
```bash
cat <<'EOF' > ~/kafka/config/kraft/server.properties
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
EOF
```

**B. Di Worker 2 (`192.168.110.203`) — `node.id=2`** (bisa langsung didorong via SSH dari `.202`):
```bash
ssh bigdata2026@192.168.110.203 "cat <<'EOF' > ~/kafka/config/kraft/server.properties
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
EOF"
```

**C. Di Worker 3 (`192.168.110.209`) — `node.id=3`** (langsung via SSH dari `.202`):
```bash
ssh bigdata2026@192.168.110.209 "cat <<'EOF' > ~/kafka/config/kraft/server.properties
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
EOF"
```

### 1.4 — Generate `CLUSTER_ID` & Format Storage di Ketiga Worker
**Wajib memakai 1 `CLUSTER_ID` yang sama** untuk ketiga worker agar tergabung dalam cluster yang sama:

```bash
# Buat 1 Cluster UUID unik
export KAFKA_CLUSTER_ID=$(~/kafka/bin/kafka-storage.sh random-uuid)
echo "KAFKA_CLUSTER_ID = $KAFKA_CLUSTER_ID"

# Node 1 (.202) diformat lokal (jangan lewat SSH ke diri sendiri)
rm -rf ~/kafka-logs
~/kafka/bin/kafka-storage.sh format -t "$KAFKA_CLUSTER_ID" -c ~/kafka/config/kraft/server.properties

# Node 2 & 3 diformat via SSH dengan UUID yang sama
for ip in 192.168.110.203 192.168.110.209; do
    echo ">>> Format storage di $ip ..."
    ssh bigdata2026@$ip "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; rm -rf ~/kafka-logs; ~/kafka/bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c ~/kafka/config/kraft/server.properties"
done
```

---

## 🚀 Tahap 2 — Menyalakan Cluster Kafka & Verifikasi Quorum (3 Broker)

```bash
# Nyalakan Kafka daemon: node 1 (.202) lokal
~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/kraft/server.properties

# Node 2 & 3 via SSH
for ip in 192.168.110.203 192.168.110.209; do
    echo ">>> Starting Kafka di $ip ..."
    ssh bigdata2026@$ip "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/kraft/server.properties"
done

# Tunggu lalu cek proses Java (jps) di ketiga worker
sleep 10
echo -n "192.168.110.202 : "; jps | grep Kafka || echo "KAFKA BELUM JALAN"
for ip in 192.168.110.203 192.168.110.209; do
    echo -n "$ip : "
    ssh bigdata2026@$ip 'jps | grep Kafka' || echo "KAFKA BELUM JALAN"
done

# Cek status KRaft Quorum (harus terlihat 1 Leader & CurrentVoters berisi id 1, 2, 3)
~/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server 192.168.110.202:9092 \
    describe --status
```
> 📸 **Screenshot 2:** Output `jps | grep Kafka` di 3 worker dan `kafka-metadata-quorum.sh describe --status` yang menampilkan `LeaderId` serta `CurrentVoters` berisi 3 node (`1, 2, 3`).

---

## 🗂️ Tahap 3 — Membuat Topic Terdistribusi (3 Partisi & 3 Replika)

Jalankan dari **Worker 1 (`.202`)**:

```bash
# Buat topic 'transaksi-kampus' dengan 3 partisi & replication-factor 3
~/kafka/bin/kafka-topics.sh \
    --bootstrap-server 192.168.110.202:9092,192.168.110.203:9092,192.168.110.209:9092 \
    --create \
    --topic transaksi-kampus \
    --partitions 3 \
    --replication-factor 3

# Lihat daftar topic
~/kafka/bin/kafka-topics.sh \
    --bootstrap-server 192.168.110.202:9092 \
    --list

# Inspeksi distribusi Leader, Replicas, dan ISR di tiap partisi
~/kafka/bin/kafka-topics.sh \
    --bootstrap-server 192.168.110.202:9092 \
    --describe \
    --topic transaksi-kampus
```
> 🔍 **Yang wajib terlihat:** `Partition: 0, 1, 2` memiliki `Leader` yang tersebar di broker `1, 2, 3`, dengan `Replicas: 1,2,3` dan `Isr: 1,2,3`.
>
> 📸 **Screenshot 3:** Output `kafka-topics.sh --describe --topic transaksi-kampus` yang memperlihatkan 3 partisi dengan `Leader`, `Replicas`, dan `Isr` lengkap.

---

## 📡 Tahap 4 — Demo Real-Time Streaming (Producer & Consumer Lintas Worker)

Siapkan **2 jendela terminal** (bisa di 2 PC berbeda atau 2 tab terminal SSH):

### Terminal A — Buka Consumer di Worker 2 (`192.168.110.203`)
```bash
~/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server 192.168.110.202:9092,192.168.110.203:9092,192.168.110.209:9092 \
    --topic transaksi-kampus \
    --from-beginning \
    --property print.partition=true \
    --property print.offset=true \
    --property print.key=true \
    --property key.separator=" | "
```

### Terminal B — Buka Producer di Worker 1 (`192.168.110.202`)
```bash
~/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server 192.168.110.202:9092,192.168.110.203:9092,192.168.110.209:9092 \
    --topic transaksi-kampus \
    --property parse.key=true \
    --property key.separator=:
```

Setelah muncul prompt `>`, ketikkan baris pesan berikut satu per satu (format `key:value`):
```text
kantin:Maulana beli kopi 15000
parkir:Rizkiana bayar parkir 3000
koperasi:Citra beli modul 25000
kantin:Budi beli nasi goreng 20000
perpustakaan:Andi denda buku 5000
koperasi:Maulana print tugas 8000
```

Perhatikan **Terminal A (Worker 2)**: setiap pesan langsung muncul secara *real-time* beserta nomor `Partition` dan `Offset`. Pesan dengan *key* yang sama (misal `kantin`) akan selalu masuk ke **partisi yang sama**!

> 📸 **Screenshot 4:** Tampilkan berdampingan **Terminal B (Producer di `.202`)** dan **Terminal A (Consumer di `.203`)** yang memperlihatkan `Partition`, `Offset`, `Key`, dan `Value` masuk secara *real-time*.

Tekan `Ctrl + C` di Terminal A (Consumer) untuk lanjut ke Tahap 5 (biarkan Producer tetap terbuka atau buka lagi nanti).

---

## ⚖️ Tahap 5 — Uji Consumer Group (Load Balancing Paralel)

Di tahap ini kita jalankan **2 Consumer dalam 1 Consumer Group (`grup-analitik`)** di dua worker berbeda untuk membuktikan pembagian partisi otomatis:

### Terminal A1 — Consumer 1 di Worker 2 (`192.168.110.203`)
```bash
~/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server 192.168.110.202:9092,192.168.110.203:9092,192.168.110.209:9092 \
    --topic transaksi-kampus \
    --group grup-analitik \
    --property print.partition=true \
    --property print.offset=true \
    --property print.key=true
```

### Terminal A2 — Consumer 2 di Worker 3 (`192.168.110.209`)
```bash
~/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server 192.168.110.202:9092,192.168.110.203:9092,192.168.110.209:9092 \
    --topic transaksi-kampus \
    --group grup-analitik \
    --property print.partition=true \
    --property print.offset=true \
    --property print.key=true
```

### Kirim 6 Pesan Baru dari Producer di Worker 1 (`.202`)
```text
kantin:Order baru #101
parkir:Order baru #102
koperasi:Order baru #103
perpustakaan:Order baru #104
kantin:Order baru #105
parkir:Order baru #106
```
Amati bahwa pesan **tidak terduplikasi** — setiap pesan hanya diterima oleh **salah satu** Consumer sesuai pembagian partisinya!

### Inspeksi Status Pembagian Partisi & Lag (`kafka-consumer-groups.sh`)
Jalankan di tab terminal baru pada Worker 1 (`.202`):
```bash
~/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server 192.168.110.202:9092 \
    --describe \
    --group grup-analitik
```
> 📸 **Screenshot 5:** Output 2 terminal Consumer (`grup-analitik`) yang menerima pesan berbeda (load balancing) + output `kafka-consumer-groups.sh --describe --group grup-analitik` yang menampilkan `PARTITION`, `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG=0`, dan `HOST` (`.203` & `.209`).

---

## 🛡️ Tahap 6 — Uji Fault Tolerance (Simulasi 1 Broker Mati / Auto-Failover)

Bagian ini adalah **pembuktian paling kuat** di depan dosen bahwa Kafka Cluster tahan terhadap kegagalan node (*fault tolerant*).

### 6.1 — Matikan Paksa Broker 3 (`192.168.110.209`)
```bash
# Matikan Kafka di Worker 3 (.209)
ssh bigdata2026@192.168.110.209 '~/kafka/bin/kafka-server-stop.sh'
sleep 5

# Cek kondisi topic sekarang (Leader yang tadinya di 3 pindah otomatis, Isr jadi 1,2)
~/kafka/bin/kafka-topics.sh \
    --bootstrap-server 192.168.110.202:9092 \
    --describe \
    --topic transaksi-kampus
```
> 📸 **Screenshot 6:** Output `kafka-topics.sh --describe` saat Broker 3 mati — terlihat `Leader` hanya `1` atau `2` (tidak ada `3`) dan `Isr` berisi 2 broker (`1,2`), sementara cluster tetap hidup.

### 6.2 — Buktikan Producer & Consumer Tetap Normal Saat 1 Node Mati
Kirim 2 pesan baru dari Producer (`.202`):
```text
darurat:Pesan saat broker 3 mati - uji 1
darurat:Pesan saat broker 3 mati - uji 2
```
Pastikan pesan tetap masuk seketika di Consumer (`.203`)!

> 📸 **Screenshot 7:** Bukti pesan `darurat:...` tetap terkirim dan diterima Consumer meski Broker 3 sedang mati.

### 6.3 — Nyalakan Kembali Broker 3 & Verifikasi *Auto-Recovery*
```bash
# Hidupkan lagi Broker 3 (.209)
ssh bigdata2026@192.168.110.209 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/kraft/server.properties"
sleep 8

# Cek lagi status topic (Isr otomatis pulih kembali menjadi 1,2,3!)
~/kafka/bin/kafka-topics.sh \
    --bootstrap-server 192.168.110.202:9092 \
    --describe \
    --topic transaksi-kampus
```
> 📸 **Screenshot 8:** Output `kafka-topics.sh --describe` setelah Broker 3 hidup kembali — `Isr` otomatis kembali lengkap `1,2,3` (*auto-recovery*).

---

## 🧹 Tahap 7 — Mematikan Cluster Setelah Praktikum & Checklist Bukti

### 7.1 — Matikan Kafka di Ketiga Worker (Setelah Selesai)
```bash
# Node 1 (.202) lokal
~/kafka/bin/kafka-server-stop.sh

# Node 2 & 3 via SSH
for ip in 192.168.110.203 192.168.110.209; do
    ssh bigdata2026@$ip '~/kafka/bin/kafka-server-stop.sh'
done
```

### 7.2 — Checklist 8 Bukti Screenshot Wajib

| No | Nama Bukti | Tahap | Hal Wajib Terlihat | Masuk ke Bagian Laporan |
|---|---|---|---|---|
| **1** | Instalasi Kafka di 3 Worker | 1.2 | Java 17 & versi Kafka `3.9.0` di `.202`, `.203`, `.209` | Bagian 2 (Instalasi & Topologi) |
| **2** | Cluster & KRaft Quorum Aktif | 2 | `jps` (`Kafka` di 3 node) & `CurrentVoters` (`1, 2, 3`) | Bagian 2 (Verifikasi Cluster) |
| **3** | Topic Terdistribusi (3P / 3R) | 3 | `Partition 0,1,2`, `Leader` tersebar, `Replicas: 1,2,3`, `Isr: 1,2,3` | Bagian 3 (Partisi & Replikasi) |
| **4** | Streaming Producer → Consumer | 4 | Pesan dari `.202` muncul real-time di `.203` + `Partition` & `Offset` | Bagian 3 (Real-Time Streaming) |
| **5** | Consumer Group Load Balancing | 5 | 2 Consumer terima pesan terpisah + `kafka-consumer-groups --describe` (`LAG=0`) | Bagian 4.1 (Load Balancing) |
| **6** | Failover Saat Broker 3 Mati | 6.1 | `Leader` berpindah ke broker `1/2`, `Isr: 1,2` | Bagian 4.2 (Fault Tolerance) |
| **7** | Streaming Tetap Jalan Saat Failover | 6.2 | Pesan `darurat:...` tetap terkirim & diterima Consumer | Bagian 4.2 (Fault Tolerance) |
| **8** | Auto-Recovery Broker 3 | 6.3 | `Isr` pulih otomatis kembali ke `1,2,3` | Bagian 4.2 (Auto-Recovery) |

---

## 🔧 Troubleshooting Singkat di Lab

- **`Connection refused` antar worker (port `9092` / `9093`):** Cek apakah `ufw` aktif di worker; jika ya, buka port atau cek konektivitas dengan `nc -zv 192.168.110.203 9092`.
- **`InconsistentClusterIdException` saat start Kafka:** Terjadi jika 3 worker diformat dengan UUID berbeda. Hapus folder `~/kafka-logs` di ke-3 worker lalu ulangi **Tahap 1.4** dengan **1 UUID yang sama**.
- **`NotEnoughReplicasException` saat kirim pesan:** Pastikan minimal 2 dari 3 broker aktif (karena `min.insync.replicas=2`). Jika hanya 1 broker yang menyala, penulisan memang sengaja ditolak demi menjaga konsistensi data.
- **Kafka gagal start padahal tidak ada error di layar:** Cek log terakhir dengan `tail -n 40 ~/kafka/logs/server.log`.
- **`requirement failed: advertised.listeners cannot use the nonroutable meta-address 0.0.0.0` saat format/start:** Alamat `CONTROLLER` pada baris `listeners` masih `0.0.0.0`. Ganti dengan IP node masing-masing, mis. `listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://192.168.110.202:9093`. Alamat `PLAINTEXT` boleh tetap `0.0.0.0`.
- **SSH/rsync selalu minta password atau `Permission denied (publickey,password)`:** Buat SSH key sekali dari `.202` dengan `ssh-keygen -t ed25519 -N ''`, lalu jalankan `ssh-copy-id bigdata2026@<ip>` untuk `.203` dan `.209`.
- **Config node tertimpa setelah `rsync ~/kafka`:** `rsync` ikut menyalin `server.properties` milik `.202`. Kirim Kafka dulu (Tahap 1.2), baru tulis config (Tahap 1.3) — atau tulis ulang config setelah rsync.
- **`Address already in use` pada port `9092`/`9093`:** Cek proses lama dengan `ss -ltnp | grep -E ':909[23]'`, lalu hentikan dengan `~/kafka/bin/kafka-server-stop.sh` atau `pkill -f kafka.Kafka`.
