# Lab Cluster 18 PC — Ubuntu + Hadoop Multi-Node

Dokumentasi instalasi massal 18 PC lab untuk praktikum Big Data.
Master `.201` sebagai controller + NameNode, `.202 - .218` sebagai worker.

## 1. Gambaran Besar

Analoginya Maul: master itu **ketua kelas** yang pegang katalog (NameNode) dan bagi tugas (ResourceManager).
17 PC worker itu **anggota kelas** yang simpan data (DataNode) dan kerjakan tugas (NodeManager).
Skrip di folder ini adalah **surat perintah massal** dari ketua ke semua anggota via SSH.

## 2. Topologi

| IP | Peran Hadoop | Keterangan |
|---|---|---|
| 192.168.110.201 | NameNode, SecondaryNameNode, ResourceManager, HistoryServer, file server, SSH controller | Master, sudah ada file server + SSH |
| 192.168.110.202 - 218 | DataNode + NodeManager (17 worker) | Sudah Ubuntu 26.04.1 LTS, SSH belum aktif |

Jaringan:

* Interface: `eno1` (sama semua karena spek identik)
* Netmask: `255.255.255.128` = `/25`, subnet `192.168.110.128/25`
* Gateway: `192.168.110.129`
* DNS: `192.168.110.129, 1.1.1.1`
* User sama semua: `bigdata2026`
* Hostname: **tidak diubah**, dipertahankan bawaan tiap PC. Skrip hanya discovery + sinkron `/etc/hosts`.

Versi:

* OS: Ubuntu 26.04.1 LTS
* Hadoop: `3.5.0` multi-node (1 master + 17 worker, replikasi 3)
* Java: `17` untuk daemon Hadoop (wajib versi Apache), `25.0.4` opsional untuk umum
* Python: `pandas, numpy, pyarrow, matplotlib, scikit-learn, jupyterlab, pyspark==3.5.0`

> Kenapa Java 17 untuk Hadoop? Dokumentasi resmi Hadoop 3.5.0 menyebut server wajib Java 17, client didukung 17 dan 21. Java 25 belum didukung dan berisiko daemon gagal start. Jadi `hadoop-env.sh` dikunci ke Java 17, Java 25 tetap diinstall untuk kebutuhan lain.

## 3. Isi Folder

```
lab-cluster-18pc/
├── inventory.txt           # 18 IP .201-.218
├── workers.txt             # 17 IP worker .202-.218
├── hostmap.csv             # hasil discovery ip,hostname,role (diisi skrip 2)
├── requirements.txt        # lib Python Big Data
├── 0-bootstrap-init.sh     # dijalankan 1x fisik di tiap target
├── 1-provision-network.sh  # set IP statis netplan eno1 dari master
├── 2-setup-base.sh         # hosts + Java + Python dari master
├── 3-install-hadoop.sh     # download 1x + sebar + config xml
├── 4-start-cluster.sh      # format namenode 1x + start dfs/yarn
├── 5-verify-cluster.sh     # cek massal + report.csv
├── 6-fix-namenode-ui.sh    # buka :9870 + file HDFS agar bisa diakses worker
└── README.md               # file ini (tanpa password)
```

## 4. Cara Pakai Berurutan

Jalankan dari master `.201` sebagai user `bigdata2026`, kecuali langkah 0.

### Langkah 0 — Sentuh fisik sekali per target `.202 - .218`

Karena SSH target masih mati, tidak ada jalan remote. Di tiap target, ketik satu baris:

```bash
curl http://192.168.110.201/bootstrap-init.sh | sudo bash
# lalu copy file 0-bootstrap-init.sh ke /srv/lab/ master sebagai bootstrap-init.sh
```

Isinya: install `openssh-server`, enable ssh, siapkan user + `authorized_keys`, buka firewall.

### Langkah 1 — Jadikan IP statis

```bash
cd lab-cluster-18pc
chmod +x *.sh
export LAB_USER=bigdata2026
# password diminta sekali via prompt aman, tidak disimpan di file
./1-provision-network.sh
```

Skrip akan: buat SSH key master kalau belum ada, copy key ke semua node (pakai password hanya sekali ini), tulis `/etc/netplan/99-lab-static.yaml` untuk `eno1` dengan `address XXX/25`, `via 192.168.110.129`, lalu `netplan apply` + `ping` gateway.

Kerjakan per batch 3-4 PC dulu kalau takut putus massal.

### Langkah 2 — Base layer

```bash
./2-setup-base.sh
```

Skrip akan: discovery hostname asli ke `hostmap.csv`, sebarkan `/etc/hosts` (append saja, tidak rename), install `openjdk-17-jdk`, coba `openjdk-25-jdk` (fallback Temurin bila apt belum ada), install Python + `requirements.txt`.

### Langkah 3 — Install Hadoop 3.5.0

```bash
./3-install-hadoop.sh
```

Skrip akan: download tarball sekali di master (hemat internet), `scp` ke 17 worker via LAN, extract ke `/opt/hadoop`, buat `dfs/name` (master) dan `dfs/data` (semua), tulis `core-site.xml`, `hdfs-site.xml` (replikasi 3), `mapred-site.xml`, `yarn-site.xml`, file `workers`, kunci `JAVA_HOME` ke Java 17, tambah `HADOOP_HOME` ke `.bashrc`.

### Langkah 4 — Start cluster

```bash
./4-start-cluster.sh
```

Hanya format NameNode bila belum pernah (`dfs/name/current/VERSION` belum ada). Jangan format ulang kalau data sudah ada. Lalu `start-dfs.sh`, `start-yarn.sh`, dan HistoryServer.

Cek UI:

* HDFS: `http://192.168.110.201:9870`
* YARN: `http://192.168.110.201:8088`
* History: `http://192.168.110.201:19888`

### Langkah 5 — Verifikasi massal

```bash
./5-verify-cluster.sh
cat report.csv
```

Diharapkan: 18 `ping ok`, 18 `ssh ok`, master `jps` ada NameNode + ResourceManager, `hdfs dfsadmin -report` tunjukkan 17 live DataNode, `yarn node -list` tunjukkan 17 RUNNING, smoke test `halo-hadoop-lab` berhasil dibaca.

### Langkah 6 — Buka :9870 + file agar bisa diakses dari .202-.218

Karena IP statis + Java sudah aman, tinggal buka pintu UI ke LAN:

```bash
./6-fix-namenode-ui.sh
```

Skrip akan: patch `hdfs-site.xml` (`dfs.namenode.http-address=0.0.0.0:9870`, `dfs.webhdfs.enabled=true`), sebar ke 18 node, buka firewall `9870,9000,9864,8088,19888` khusus subnet `192.168.110.128/25`, restart HDFS tanpa format (data aman), lalu tes `curl` dari `.202` dan `.203`.

Cara akses dari worker setelah ini:

* Browser worker: `http://192.168.110.201:9870` → Utilities → Browse filesystem
* Terminal worker: `hdfs dfs -ls /`, `hdfs dfs -put data.csv /tugas/`, `hdfs dfs -cat /tugas/data.csv`
* WebHDFS: `curl "http://192.168.110.201:9870/webhdfs/v1/?op=LISTSTATUS&user.name=bigdata2026"`
* PySpark: `spark.read.text("hdfs://192.168.110.201:9000/tugas/data.csv")`

## 5. Troubleshooting Cepat

* `ssh: connection refused` → ulangi Langkah 0 di PC itu, pastikan `systemctl status ssh` aktif.
* `netplan apply` putus → cek `INTERFACE=eno1` dengan `ip a`, cek YAML indent 2 spasi, rollback dari `/etc/netplan/` backup.
* DataNode tidak muncul di `:9870` → cek `/etc/hosts` sama semua, cek `JAVA_HOME` di `hadoop-env.sh` mengarah ke Java 17, cek firewall port 9000, 9864, 8088.
* `hadoop version` beda → pastikan `/tmp/hadoop-3.5.0.tar.gz` sama, hapus `/opt/hadoop` lalu ulangi Langkah 3 untuk node itu saja.
* Format ulang tidak sengaja → DataNode perlu dibersihkan `dfs/data` + restart, atau data hilang. Jangan format di cluster produksi praktikum.

## 6. Keamanan

Password lab **tidak ditulis** di repo ini. Semua skrip memakai pola:

```bash
read -rsp "Enter password: " LAB_PASSWORD
export LAB_PASSWORD
```

Hanya dipakai sekali untuk `ssh-copy-id` awal, selebihnya full SSH key. Cabut akses `NOPASSWD` setelah selesai bila lab menuntut ketat, dan ganti password default setelah semester berjalan.

## 7. Perintah Harian

```bash
# start
/opt/hadoop/sbin/start-dfs.sh
/opt/hadoop/sbin/start-yarn.sh

# stop
/opt/hadoop/sbin/stop-yarn.sh
/opt/hadoop/sbin/stop-dfs.sh

# cek cepat
hdfs dfsadmin -report | head -n 40
yarn node -list
```

Selamat praktikum Maul — kalau 17 DataNode sudah hijau semua di `:9870`, cluster siap dipakai untuk job MapReduce / PySpark pertama.
