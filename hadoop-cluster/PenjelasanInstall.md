# Penjelasan Prosedur Instalasi Hadoop Cluster 18 PC
**Mata Kuliah:** Big Data Analysis  
**Nama:** Maulana  
**Semester:** 5 — Ilmu Komputer  
**Versi Hadoop:** Apache Hadoop 3.5.0  
**Topologi Cluster:** 1 Master Node + 17 Worker Nodes  

---

## Gambaran Besar Arsitektur

Sebelum masuk ke prosedur teknis, penting untuk memahami **arsitektur** yang kita bangun.

Hadoop Cluster terdiri dari **1 Master Node** (PC dengan IP 192.168.110.201) dan **17 Worker Node** (PC dengan IP 192.168.110.202 hingga .218), semua terhubung melalui jaringan LAN.

Hadoop memiliki **dua lapisan utama**:
- **HDFS (Hadoop Distributed File System):** Menangani penyimpanan data yang tersebar di semua PC.
- **YARN (Yet Another Resource Negotiator):** Menangani pembagian tugas komputasi (CPU & RAM) ke semua PC.

Pada Master Node berjalan: NameNode, ResourceManager, SecondaryNameNode, JobHistoryServer.
Pada setiap Worker Node berjalan: DataNode, NodeManager.

---

## Langkah 1 — Persiapan Prasyarat di Semua Node

**Konsep:** Sebelum Hadoop bisa berjalan, setiap PC di cluster harus memiliki fondasi yang sama — sistem operasi yang bersih, Java, dan user yang dikonfigurasi dengan benar.

### Yang Dilakukan:

1. **Instalasi Java 17 (OpenJDK)** di semua 18 PC.
   - *Alasannya:* Hadoop ditulis dalam bahasa Java. Java adalah "mesin" yang menjalankan semua proses Hadoop. Versi 17 dipilih karena ini adalah versi LTS (Long-Term Support) yang direkomendasikan untuk Hadoop 3.5.0.
   - Perintah: `sudo apt install openjdk-17-jdk -y`

2. **Konfigurasi JAVA_HOME** di file hadoop-env.sh.
   - *Alasannya:* Hadoop tidak langsung menggunakan Java yang ada di sistem, melainkan membaca variabel JAVA_HOME untuk mengetahui di mana lokasi Java berada. Tanpa ini, seluruh daemon Hadoop akan gagal start dengan pesan error: JAVA_HOME is not set.
   - Konfigurasi: `export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`

3. **Konfigurasi user bigdata2026** dengan akses sudo tanpa password.
   - *Alasannya:* Script instalasi perlu hak akses root untuk menyalin file ke /opt/hadoop, namun harus bisa berjalan otomatis tanpa interaksi manual di 18 PC sekaligus.

---

## Langkah 2 — Konfigurasi SSH Tanpa Password (Passwordless SSH)

**Konsep:** Ini adalah fondasi terpenting dari sebuah cluster. Master Node perlu bisa "masuk" ke setiap Worker Node secara otomatis tanpa dimintai password, karena saat kita menjalankan satu perintah di Master (misalnya start-dfs.sh), Master akan mengirim perintah yang sama ke 17 Worker secara bersamaan via SSH.

### Analogi Sederhana:
SSH Key seperti kartu akses elektronik. Master memiliki "kartu" (Private Key), dan setiap Worker dipasangi "sensor" yang mengenali kartu tersebut (Public Key di ~/.ssh/authorized_keys).

### Yang Dilakukan:
1. Generate SSH Key Pair di PC Master: `ssh-keygen -t ed25519`
2. Distribusi Public Key ke semua 17 Worker: `ssh-copy-id bigdata2026@192.168.110.20X`
3. Verifikasi dengan SSH dari Master ke Worker — seharusnya langsung masuk tanpa prompt password.

---

## Langkah 3 — Instalasi dan Distribusi Binari Hadoop

**Konsep:** File instalasi Hadoop (berukuran ±554 MB) hanya diunduh SEKALI di PC Master, kemudian didistribusikan ke semua 17 Worker menggunakan SCP (Secure Copy). Ini jauh lebih efisien daripada mengunduh di masing-masing PC.

### Yang Dilakukan:
1. **Unduh Hadoop 3.5.0** dari Apache mirror ke PC Master.
2. **Ekstrak dan distribusikan** ke semua node di path /opt/hadoop.
   - *Alasannya path /opt:* Di Linux, /opt adalah konvensi standar untuk menyimpan software pihak ketiga.

3. **Tulis file konfigurasi XML cluster:**

| File | Fungsi |
|------|--------|
| core-site.xml | Mendefinisikan alamat NameNode (inti dari HDFS) |
| hdfs-site.xml | Mengatur replikasi data dan path penyimpanan DataNode |
| mapred-site.xml | Mengonfigurasi MapReduce agar menggunakan YARN |
| yarn-site.xml | Mendefinisikan alamat ResourceManager |
| workers | Daftar IP semua Worker Node |

### Detail Konfigurasi Penting:

core-site.xml mendefinisikan alamat NameNode:
`fs.defaultFS = hdfs://bigdata2026-HP-ProOne-400-G6-24-All-in-One-PC:9000`

hdfs-site.xml mengatur faktor replikasi data:
`dfs.replication = 3`
Artinya setiap file yang disimpan di HDFS akan otomatis diduplikasi ke 3 PC berbeda, sehingga jika 1 PC mati, data tidak hilang.

---

## Langkah 4 — Konfigurasi DNS Lokal (/etc/hosts)

**Konsep:** Ini adalah troubleshooting kritis yang ditemukan saat instalasi. Secara default, sistem operasi Ubuntu memetakan hostname lokal ke IP 127.0.1.1 (localhost), bukan ke IP jaringan yang sebenarnya (192.168.110.201).

### Masalah yang Terjadi:
Worker Node mencoba menghubungi NameNode, namun me-resolve hostname Master ke 127.0.1.1 (dirinya sendiri), bukan ke 192.168.110.201 (PC Master). Akibatnya Worker terus gagal terhubung, terlihat dari log:

  Retrying connect to server: bigdata2026-HP-ProOne-400-G6-24-All-in-One-PC/127.0.1.1:9000

### Solusinya:
Menambahkan mapping yang benar di file /etc/hosts di semua Worker Node:
`192.168.110.201 bigdata2026-HP-ProOne-400-G6-24-All-in-One-PC`

Dengan ini, ketika Worker mencari alamat Master, sistem akan menggunakan IP yang benar di jaringan LAN, bukan localhost.

---

## Langkah 5 — Format NameNode dan Menjalankan Cluster

**Konsep:** Sebelum pertama kali dipakai, HDFS perlu "diformat" — mirip seperti memformat flashdisk baru. Proses ini membuat struktur direktori metadata yang dibutuhkan NameNode untuk mencatat semua file di cluster.

> PENTING: Format hanya boleh dilakukan SEKALI pada saat pertama kali. Jika diformat ulang saat cluster sudah berisi data, seluruh data akan hilang karena NameNode tidak akan mengenali data di DataNode lagi.

### Urutan Menjalankan Cluster:
1. Format NameNode (hanya sekali): `hdfs namenode -format`
2. Jalankan HDFS: `/opt/hadoop/sbin/start-dfs.sh`
3. Jalankan YARN: `/opt/hadoop/sbin/start-yarn.sh`
4. Jalankan History Server: `mapred --daemon start historyserver`

### Hasil Verifikasi Akhir:
- Live datanodes (17) — Semua 17 Worker terhubung ke HDFS
- Total Nodes: 17 — Semua 17 Worker terdaftar di YARN

---

## Langkah 6 — Membuka Akses Web UI

**Konsep:** Hadoop menyediakan antarmuka web (dashboard) bawaan yang memungkinkan administrator memantau status cluster secara real-time tanpa perlu menggunakan command line.

### Cara Akses dari Browser (PC mana saja di lab):

| Dashboard | URL | Fungsi |
|-----------|-----|--------|
| HDFS NameNode UI | http://192.168.110.201:9870 | Memantau kapasitas storage, jumlah DataNode, file di HDFS |
| YARN ResourceManager UI | http://192.168.110.201:8088 | Memantau job yang berjalan, antrian, penggunaan CPU/RAM |

---

## Ringkasan Alur Instalasi

1. Install Java 17 + Konfigurasi User
2. Setup SSH Key Passwordless (Master ke semua Worker)
3. Download & Distribusi Hadoop + Tulis Config XML
4. Fix /etc/hosts (DNS Lokal di semua Worker)
5. Format NameNode lalu Start HDFS lalu Start YARN
6. Verifikasi (17 DataNode + 17 NodeManager RUNNING)
7. Akses Web UI dari Browser semua PC

---

## Perintah Operasional Sehari-hari

### Mematikan Cluster (Saat Selesai Lab):
`/opt/hadoop/sbin/stop-yarn.sh`  (Matikan YARN dulu)
`/opt/hadoop/sbin/stop-dfs.sh`   (Baru matikan HDFS)

### Menghidupkan Kembali Cluster (Saat Mulai Lab):
`/opt/hadoop/sbin/start-dfs.sh`  (Hidupkan HDFS dulu)
`/opt/hadoop/sbin/start-yarn.sh` (Baru hidupkan YARN)

### Cek Status Node:
`hdfs dfsadmin -report | grep "Live datanodes"`
`yarn node -list | grep "Total Nodes"`

### Cek Proses (jps) — "Task Manager" versi Hadoop:
Di Master akan muncul: NameNode, ResourceManager, SecondaryNameNode, JobHistoryServer
Di Worker akan muncul: DataNode, NodeManager

---

## Spesifikasi Cluster

| Komponen | Detail |
|----------|--------|
| Total PC | 18 unit |
| Master Node | 1 PC (IP: 192.168.110.201) |
| Worker Node | 17 PC (IP: 192.168.110.202 hingga .218) |
| OS | Ubuntu 26.04.1 LTS |
| Software | Apache Hadoop 3.5.0 |
| Java | OpenJDK 17 (LTS) |
| Total Kapasitas HDFS | Sekitar 4.10 TB (gabungan 17 Worker) |
| Replikasi Data | 3x (setiap file disimpan di 3 PC berbeda) |

---
*Dokumentasi ini dibuat berdasarkan proses instalasi nyata yang dilakukan pada 23 September 2026 di laboratorium komputer.*
