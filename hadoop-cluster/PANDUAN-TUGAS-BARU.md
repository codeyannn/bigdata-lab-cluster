# Panduan Praktikum HDFS, Konsistensi, Failover & Log Aggregation
**Mata Kuliah:** Big Data Analysis  
**Nama:** Maulana  
**Cluster:** 18 PC (1 Master 192.168.110.201, 17 Worker .202-.218, Secondary NameNode 192.168.110.219)  
**Hadoop:** 3.5.0  

---

## TUGAS 11 — Kumpulkan File .txt Berupa Kata (Minimal 10 GB)

### Konsep Dasar
HDFS memecah file menjadi blok 128 MB dan menyebarkannya ke 17 DataNode. Kalau satu file
10 GB dipecah jadi 80 blok, maka 80 blok bisa diproses 80 worker sekaligus.

Analogi: bayangkan memindahkan 1.000 buku dari gudang ke rak. Bawa 50 buku sekaligus
pakai 20 orang jauh lebih cepat daripada 1 orang bawa 50 buku bolak-balik. Blok adalah
muatan per orang.

Karena itu file .txt dibuat banyak (52 file), bukan satu file 10 GB. Tujuannya supaya
sebaran blok ke 17 DataNode benar-benar terlihat.

### Langkah Praktik

**0. Pastikan worker bisa menghubungi NameNode:**
```bash
export HADOOP_HOME=/opt/hadoop
export PATH="$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin"
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

hdfs dfs -ls /
```
Kalau gagal, cluster belum jalan atau `core-site.xml` worker belum menunjuk master.

**1. Jalankan skrip pengumpulan file kata:**
```bash
cd ~/lab-cluster-18pc
chmod +x 9-tugas1-kumpulkan-kata.sh

./9-tugas1-kumpulkan-kata.sh
```
Skrip ini membuat 52 file .txt (masing-masing 9.000.000 baris kata), meng-upload satu
per satu ke `/praktikum/kata`, lalu menghapus file lokal supaya kuota disk worker tidak
habis. Totalnya sekitar 10,17 GiB.

**2. Cek ukuran total di HDFS:**
```bash
hdfs dfs -du -s -h /praktikum/kata
```
Harus menunjukkan total sekitar 10 GiB dan jumlah file 52.

**3. Cek sebaran blok antar DataNode:**
```bash
hdfs fsck /praktikum/kata -files -blocks -locations 2>/dev/null \
  | grep -oE '192\.168\.110\.[0-9]+' | sort -u
```
Kalau muncul 17 IP berbeda, berarti file benar-benar tersebar ke semua worker.

**4. Sample isi file:**
```bash
hdfs dfs -cat /praktikum/kata/kata_001.txt | head -5
```

**5. Cek jumlah blok total:**
```bash
hdfs fsck /praktikum/kata -files -blocks 2>/dev/null | grep "Total blocks"
```
Perkiraan: 52 file x 200 MB / 128 MB = 80 blok per file, total sekitar 4.160 blok.

### Varian B — Satu File .txt Besar (Minimal 10 GiB)

Kalimat "kumpulin file .txt berupa kata" bisa dibaca dua arah: kumpulan file, atau satu
file besar. Supaya aman, kedua bentuk dikerjakan. Varian B membuat **satu file .txt
berisi 371.255.801 baris kata** (10,03 GiB) yang di-stream langsung ke HDFS.

**Kenapa di-stream, bukan disimpan lokal dulu:**
File 10 GiB tidak muat di `/tmp` worker (dialami di sesi lalu: "Disk quota exceeded").
Dengan pipe `awk | hdfs dfs -put -`, data mengalir langsung dari generator ke DataNode
tanpa pernah tersimpan penuh di disk lokal. Teknik ini sama dengan yang dipakai di
Tugas 9 (`dd if=/dev/zero | hdfs dfs -put -`).

**1. Jalankan skripnya (di WORKER):**
```bash
cd ~/Downloads/lab-cluster-18pc
chmod +x 9b-tugas1-file-besar-kata.sh
./9b-tugas1-file-besar-kata.sh
```

**2. Upload dilakukan per potongan (8 potongan), bukan sekaligus:**
```bash
# Potongan pertama membuat file, berikutnya menambah di ujung (append-only)
generate_words 50000000 0        | hdfs dfs -put - /praktikum/kata/big_10gb_kata.txt
generate_words 50000000 50000000 | hdfs dfs -appendToFile - /praktikum/kata/big_10gb_kata.txt
```

**3. Verifikasi:**
```bash
hdfs dfs -stat '%s' /praktikum/kata/big_10gb_kata.txt
hdfs dfs -cat /praktikum/kata/big_10gb_kata.txt | wc -l
hdfs dfs -cat /praktikum/kata/big_10gb_kata.txt | head -5
hdfs fsck /praktikum/kata/big_10gb_kata.txt -files -blocks 2>/dev/null | grep -E 'Status|replication'
```

**4. Perbandingan kedua varian (bagus untuk dianalisis di laporan):**

| Aspek | Varian A (52 file) | Varian B (1 file) |
|---|---|---|
| Jumlah file | 52 | 1 |
| Ukuran per file | 200 MB | 10,03 GiB |
| Jumlah blok | 4.160 | 84 |
| Blok per file | 2 | 84 |
| Sifat file | immutable, bisa diubah via rename | append-only selama dibuat |
| Bukti yang ditampilkan | sebaran ke 17 DataNode | satu file besar dipecah jadi 84 blok |

### Catatan
- Kalau gagal dengan "Disk quota exceeded", pindahkan staging ke mount lain:
  ```bash
  WORK_DIR=/data/kata ./9-tugas1-kumpulkan-kata.sh
  ```
- Skrip bisa di-resume. File yang sudah ada di HDFS otomatis dilewati, bukan di-upload ulang.

---

## TUGAS 12 — Mengubah Isi File dan Menguji Konsistensinya

### Konsep Dasar
HDFS dirancang untuk satu jenis akses: **tulis sekali, baca banyak**. Immutable data
membedakan sistem terdistribusi jadi jauh lebih sederhana, karena tidak ada konflik
antar writer.

Kalau file harus diubah, polanya adalah:
```bash
hdfs dfs -put -f file_baru /path/tmp   # tulis ke nama sementara
hdfs dfs -mv -f /path/tmp /path/akhir  # rename, atomik
```
Rename di HDFS bersifat atomik: pembaca tidak akan pernah melihat file setengah jadi,
melainkan versi lama atau versi baru.

### Langkah Praktik

**1. Jalankan skrip uji konsistensi:**
```bash
cd ~/lab-cluster-18pc
chmod +x 10-tugas2-uji-konsistensi.sh

./10-tugas2-uji-konsistensi.sh
```

Skrip menjalankan 5 uji. Ringkasannya:

| Uji | Yang Diuji | Harap |
|---|---|---|
| 1 | Read-after-write | md5 lokal = md5 terbaca dari HDFS |
| 2 | Update atomik + reader paralel | 0 torn read |
| 3 | Tulis langsung menimpa file aktif | bisa muncul torn read |
| 4 | Checksum CRC32 | 1 byte berubah terdeteksi |
| 5 | Append-only | append jalan, edit in-place tidak ada |

**2. Uji manual read-after-write:**
```bash
printf 'baris-1\nbaris-2\n' > /tmp/cek.txt
hdfs dfs -put -f /tmp/cek.txt /uji/manual.txt

md5sum /tmp/cek.txt | awk '{print $1}'
hdfs dfs -cat /uji/manual.txt | md5sum | awk '{print $1}'
```
Kedua hash harus sama.

**3. Uji manual bahwa HDFS menolak edit in-place:**
```bash
# File HDFS tidak bisa dibuka untuk diedit di tengah.
# Yang bisa hanya append di ujung:
printf 'baris-tambahan\n' > /tmp/tambah.txt
hdfs dfs -appendToFile /tmp/tambah.txt /uji/manual.txt

hdfs dfs -cat /uji/manual.txt
```

**4. Uji manual deteksi korrupti lewat checksum:**
```bash
# CRC32 file di HDFS vs file lokal
hdfs dfs -checksum /uji/manual.txt
hdfs dfs -checksum /tmp/cek.txt

# Rusakkan 1 byte di file lokal, lalu bandingkan lagi
printf 'X' | dd of=/tmp/cek.txt bs=1 seek=0 conv=notrunc status=none
hdfs dfs -checksum /tmp/cek.txt
```
Nilai CRC berubah setelah file dirusak. Artinya HDFS punya mekanisme deteksi korrupti.

**5. Uji manual pembuktian update atomik:**
```bash
# Tulis versi baru ke file sementara
printf 'isi-versi-baru\n' > /tmp/baru.txt
hdfs dfs -put -f /tmp/baru.txt /uji/pointer.tmp

# Catat isi sebelum rename
hdfs dfs -cat /uji/pointer.txt

# Rename ke nama final (hapus pointer lama dulu, karena -mv tidak punya flag -f)
hdfs dfs -rm -f /uji/pointer.txt
hdfs dfs -mv /uji/pointer.tmp /uji/pointer.txt
hdfs dfs -cat /uji/pointer.txt
```

### Catatan
- Uji 3 sengaja memakai pola yang tidak aman. Kalau tidak muncul torn read pun itu
  tetap hasil valid, karena ada race condition. Yang penting perbandingan UJI 2 vs UJI 3.
- Rename di HDFS hanya atomik kalau nama tujuan belum ada. Kalau nama tujuan sudah ada,
  HDFS menghapus yang lama dulu baru rename, jadi ada jendela singkat file tidak ada.
  Reader yang teliti perlu menangani itu dengan retry.
- **Jalankan saat cluster kosong.** Kalau ada upload besar lain yang jalan bersamaan
  (misal Tugas 11), pipeline ke DataNode jadi antre dan setiap ack bisa memakan
  60 detik (`Slow ReadProcessor ... took 60015ms`). Hasilnya tetap benar, tapi jauh
  lebih lambat dan angkanya kurang representatif.
- **`hdfs dfs -mv` tidak punya flag `-f`.** Usage resmi Hadoop 3.5.0 hanya
  `[-mv <src> ... <dst>]`. Kalau pakai `-mv -f`, Hadoop keluar dengan
  `Illegal option -f` lalu menampilkan dump usage yang sangat panjang.
- **HATI-HATI: membaca file yang sedang ditulis bisa menghasilkan false positive.**
  Kalau pembaca menangkap file yang masih punya write lease, isinya parsial dan
  md5-nya beda. Itu bukan ketidakkonsistenan data, tapi artefak cara pengujiannya.
  Karena itu di skrip, publish selalu lewat nama sementara lalu rename.
- Hasil reader diklasifikasi 3 kategori supaya angkanya tidak menyesatkan:
  `OK` (isi utuh), `TORN` (isi tidak lengkap = masalah konsistensi), dan `ERR`
  (baca gagal karena konflik lease = bukan masalah konsistensi).

---

## TUGAS 13 — Turnover NameNode dan Secondary NameNode

### Konsep Dasar
NameNode adalah satu titik kebenaran untuk semua metadata HDFS: nama file, lokasi blok,
dan hak akses. Kalau NameNode mati, seluruh cluster berhenti walaupun 17 DataNode
masih sehat dan data masih utuh di disk.

Metadata HDFS yang konsisten butuh dua hal:
- **fsimage** = snapshot metadata, butuh waktu untuk ditulis
- **edits** = log perubahan, kecil tapi tumbuh terus

NameNode menulis fsimage secara berkala (default 1 jam), dan edits menumpuk selama itu.
**Secondary NameNode (2NN)** menarik fsimage dari NameNode secara berkala,
menggabungkannya dengan salinan edits, lalu menghasilkan fsimage baru yang rapi.
NameNode lalu bisa memangkas edits-nya.

Jadi 2NN bukan "cadangan NameNode". Ia tidak ada voting, tidak ada split-brain.
Fungsinya adalah **mesin pemroses checkpoint**.

Peran yang ditukar di tugas ini:

| | Sebelum | Sesudah |
|---|---|---|
| `192.168.110.201` | NameNode + ResourceManager | Secondary NameNode + ResourceManager |
| `192.168.110.219` | Secondary NameNode | NameNode |

ResourceManager sengaja tidak dipindah supaya job YARN tidak ikut terganggu.

### Prosedur

> [!WARNING]
> Operasi ini menghentikan NameNode beberapa saat dan mengubah core-site.xml di 18 node.
> Kerjakan setelah Tugas 11 dan 12 selesai, supaya data sudah aman di HDFS.
> Jangan jalankan kalau sedang ada job YARN yang penting.

**1. Cek posisi sebelum turnover (jalankan di MASTER):**
```bash
cd ~/lab-cluster-18pc
chmod +x 11-tugas3-turnover-namenode.sh

./11-tugas3-turnover-namenode.sh status
```
Outputnya menunjukkan daemon mana yang jalan di `.201` dan `.219`, plus txid fsimage
masing-masing.

**2. Pastikan NameNode dan 2NN sama-sama hidup:**
```bash
jps | grep -i namenode
ssh bigdata2026@192.168.110.219 "jps | grep -i secondary"
```
Kalau 2NN di `.219` belum jalan, start dulu:
```bash
ssh bigdata2026@192.168.110.219 \
  "/opt/hadoop/bin/hdfs --daemon start secondarynamenode"
```

**3. Jalankan turnover (promote):**
```bash
./11-tugas3-turnover-namenode.sh promote
```
Skrip berjalan 6 tahap dengan konfirmasi di tiap tahap:

| Tahap | Yang Dilakukan |
|---|---|
| 1 | Set periode checkpoint 60 detik di 18 node, restart NN + 2NN, tunggu 2NN menarik checkpoint |
| 2 | Stop NameNode di master |
| 3 | Salin fsimage dari checkpoint 2NN ke `.219`, salin juga edits in-progress dari master |
| 4 | Tukar `fs.defaultFS` dan `secondary.http-address` di 18 node, backup config otomatis |
| 5 | Start NameNode di `.219`, start Secondary NameNode di `.201` |
| 6 | Restart DataNode di 17 worker |

**4. Verifikasi dari worker:**
```bash
hdfs dfsadmin -report | grep -E 'Live datanodes|Dead datanodes'
hdfs dfs -ls /praktikum
hdfs dfs -ls /praktikum/kata | head
```
Harus 17 Live datanodes, 0 Dead, dan data lama masih ada.

**5. Cek Web UI di lokasi baru:**
```bash
# Dari browser di worker
# http://192.168.110.219:9870  -> NameNode (sudah pindah)
# http://192.168.110.201:9868  -> Secondary NameNode (sudah pindah)
```

**6. Kembalikan ke posisi semula (failback):**
```bash
./11-tugas3-turnover-namenode.sh failback
```
Setelah selesai, NameNode kembali ke `.201` dan 2NN kembali ke `.219`.

**7. Cek status akhir:**
```bash
./11-tugas3-turnover-namenode.sh status
```

### Peringatan
- Tunggu minimal 2 menit setelah tahap 1 selesai supaya 2NN benar-benar punya fsimage
  yang sama dengan master. Kalau tidak sinkron, transaksi terakhir mungkin belum tercakup.
- Konfigurasi lama otomatis dibackup dengan suffix `.bak-promote-<timestamp>`. Cara
  rollback manual:
  ```bash
  cd /opt/hadoop/etc/hadoop
  cp core-site.xml.bak-promote-* core-site.xml
  cp hdfs-site.xml.bak-promote-* hdfs-site.xml
  ```
- Ini failover manual, bukan Hadoop HA. Di cluster produksi, HA + ZooKeeper bisa
  failover otomatis dalam hitungan detik.

---

## TUGAS 14 — Log Aggregation untuk Banyak User

### Konsep Dasar
Setiap job YARN menghasilkan log container di disk lokal NodeManager tempat job itu
jalan. Di cluster 17 PC:

```
Job user A  ->  log di pc207/logs/container/app_123
Job user B  ->  log di pc211/logs/container/app_124
Job user C  ->  log di pc205/logs/container/app_125
```

Semua log tercecer. User tidak tahu job-nya jalan di PC mana, dan admin harus SSH ke
17 PC untuk mencari log.

**YARN Log Aggregation** memindahkan log container ke HDFS:
```
/tmp/logs/<user>/logs/<applicationId>/
```
Sekarang semua user akses log dari satu tempat, log bisa di-retensi 7 hari lalu
dihapus otomatis. Inilah "satu basis log" untuk banyak user.

### Langkah Praktik

**1. Aktifkan log aggregation (jalankan di MASTER):**
```bash
cd ~/lab-cluster-18pc
chmod +x 12-tugas4-aktifkan-log-aggregation.sh

./12-tugas4-aktifkan-log-aggregation.sh
```
Skrip ini menulis 5 property di `yarn-site.xml` semua node, lalu restart YARN:

```xml
<property>
  <name>yarn.log-aggregation.enable</name>
  <value>true</value>
</property>
<property>
  <name>yarn.log-aggregation.retain-seconds</name>
  <value>604800</value>
</property>
<property>
  <name>yarn.log-aggregation.file-formats</name>
  <value>File,IndexedFile</value>
</property>
<property>
  <name>yarn.log-aggregation.retain-check-interval-seconds</name>
  <value>3600</value>
</property>
<property>
  <name>yarn.nodemanager.log-dir</name>
  <value>/opt/hadoop/logs/container</value>
</property>
```

**2. Cek NodeManager setelah restart (jalankan di WORKER):**
```bash
yarn node -list
```
Harus 17 NodeManager berstatus RUNNING.

**3. Jalankan job contoh dan verifikasi lognya (jalankan di WORKER):**
```bash
chmod +x 13-tugas4-verifikasi-log.sh
./13-tugas4-verifikasi-log.sh
```

**4. Cek manual log yang sudah terkumpul di HDFS:**
```bash
hdfs dfs -ls -R /tmp/logs/$(whoami)/logs/
```
Isinya per aplikasi:
```
/tmp/logs/bigdata2026/logs/application_1750000000000_0001/
```

**5. Cek manual isi salah satu log container:**
```bash
LOG_FILE=$(hdfs dfs -ls -R /tmp/logs/$(whoami)/logs/ | grep '\.log$' | head -1 | awk '{print $NF}')
hdfs dfs -cat "$LOG_FILE" | head -20
```

**6. Bandingkan dengan log lokal di worker (sebelum diagregasi):**
```bash
ls -1 /opt/hadoop/logs/container | head
find /opt/hadoop/logs/container -maxdepth 2 -type f | wc -l
```
Perbedaannya: log lokal ada di 17 PC terpisah, log agregasi ada di satu tempat di HDFS.

**7. Cek konfigurasi dari sisi master:**
```bash
ssh bigdata2026@192.168.110.201 \
  "grep -A1 'yarn.log-aggregation.enable' /opt/hadoop/etc/hadoop/yarn-site.xml"
```

### Catatan
- Log baru masuk HDFS setelah job **selesai** dan NodeManager selesai memindahkan log
  container. Tunggu 1-2 menit setelah job selesai.
- Kalau `hadoop-mapreduce-examples` tidak ada di cluster, skrip verifikasi akan
  melewati job MapReduce dan langsung ke bagian agregasi log. Cek dulu:
  ```bash
  ls /opt/hadoop/share/hadoop/mapreduce/ | grep examples
  ```

---

## Troubleshooting

**`hdfs dfs -ls /` gagal dengan "Unknown command: dfs"**

Ini bukan error HDFS, tapi client Hadoop yang salah versi. PC lab punya Hadoop 1.x
bawaan sistem di `/usr/bin/hdfs`, dan karena `3-install-hadoop.sh` meng-*append* ke
PATH, Hadoop lama itu menang lebih dulu. Hadoop 1.x tidak mengenal subcommand `dfs`
(dulu perintahnya `hadoop fs`).

```bash
# Cek dulu
which -a hdfs
hdfs version

# Perbaikan untuk sesi ini
export PATH="/opt/hadoop/bin:/opt/hadoop/sbin:$PATH"

# Perbaikan permanen
cat >> ~/.bashrc <<'EOF'

export HADOOP_HOME=/opt/hadoop
export PATH="/opt/hadoop/bin:/opt/hadoop/sbin:$PATH"
EOF
source ~/.bashrc
```

**`hdfs dfs -ls /` gagal dengan "Connection refused" ke 192.168.110.219:9000**

`core-site.xml` di worker masih menunjuk ke `.219` (sisa percobaan failover manual di
sesi sebelumnya), padahal NameNode sebenarnya ada di `.201`. `.219` hanya menjalankan
Secondary NameNode yang listen di port 9868, bukan 9000.

```bash
# Cek manual dari worker
grep -A1 'fs.defaultFS' /opt/hadoop/etc/hadoop/core-site.xml
timeout 3 bash -c 'cat < /dev/null > /dev/tcp/192.168.110.201/9000' \
  && echo ".201:9000 OPEN" || echo ".201:9000 TUTUP"
```

Perbaikannya harus dari MASTER, karena master yang punya SSH key ke 17 worker:
```bash
./11-tugas3-turnover-namenode.sh repair
```

**`hdfs dfs -ls /` gagal dengan "The command could not be located because ... is not included in the PATH"**

PATH rusak karena salah ketik saat `export PATH=`. Pulihkan dulu:
```bash
export PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PATH="/opt/hadoop/bin:/opt/hadoop/sbin:$PATH"
```

**Upload di Tugas 11 gagal dengan "Disk quota exceeded"**
Kuota `/tmp` worker penuh. Skrip sudah pakai `$HOME` sebagai staging, tapi kalau
`$HOME` juga penuh, arahkan staging ke mount lain: `WORK_DIR=/data/kata ./9-tugas1-kumpulkan-kata.sh`

**Tugas 11 keluar sebelum target tercapai**
Skrip punya loop top-up yang menambah file otomatis. Kalau masih kurang, jalankan
ulang skrip. File yang sudah ada di HDFS akan dilewati, bukan di-upload ulang.

**Tugas 13: "2NN belum sinkron dengan master"**
2NN menarik checkpoint setiap `dfs.secondary.namenode.checkpoint.period` (default 1 jam).
Skrip sudah menurunkan periodenya ke 60 detik, tapi kalau di interrupt sebelum
checkpoint pertama jadi, tunggu 2 menit lalu jalankan ulang `./11-... promote`.

**Tugas 13: DataNode tidak muncul di `dfsadmin -report` setelah turnover**
DataNode menyimpan alamat NameNode saat start. Config sudah berubah tapi daemon masih
punya address lama. Solusinya sudah otomatis ada di skrip (restart DataNode di 17
worker). Kalau masih gagal, cek manual satu worker:
```bash
ssh bigdata2026@192.168.110.202 "grep -A1 fs.defaultFS /opt/hadoop/etc/hadoop/core-site.xml"
```

**Tugas 14: folder `/tmp/logs/<user>/logs` kosong**
Log baru diagregasi setelah job **selesai** dan NodeManager memindahkan log container.
Tunggu 1-2 menit setelah job selesai, lalu jalankan ulang skrip verifikasi.

**Tugas 14: job MapReduce tidak jalan**
Cluster ini tidak membawa jar `hadoop-mapreduce-examples`. Script akan melewatinya dan
tetap menampilkan bagian agregasi log. Untuk job contoh, pakai PySpark atau job
mandiri. Ask alternatively, cek dulu:
```bash
ls /opt/hadoop/share/hadoop/mapreduce/ | grep examples
```

**Kemergency: cluster tidak bisa diakses setelah failover**
Di master, kembalikan konfigurasi dari backup:
```bash
cd /opt/hadoop/etc/hadoop
cp core-site.xml.bak-promote-* core-site.xml
cp hdfs-site.xml.bak-promote-* hdfs-site.xml
# sebar ulang ke 18 node, lalu start NameNode di .201
```
Backup otomatis dibuat oleh skrip dengan suffix `.bak-promote-<timestamp>`.

---

## Ringkasan Perintah Penting

| Perintah | Fungsi |
|----------|--------|
| `hdfs dfs -put -f <src> <dst>` | Upload file ke HDFS (timpa kalau ada) |
| `hdfs dfs -cat <path>` | Baca isi file dari HDFS |
| `hdfs dfs -ls -R <path>` | Lihat isi direktori HDFS rekursif |
| `hdfs dfs -du -s -h <path>` | Lihat total ukuran di HDFS |
| `hdfs dfs -mv -f <src> <dst>` | Rename atomik (pola update aman) |
| `hdfs dfs -appendToFile <src> <dst>` | Tambah data di ujung file HDFS |
| `hdfs dfs -checksum <path>` | CRC32 file HDFS atau file lokal |
| `hdfs fsck <path> -files -blocks -locations` | Lihat detail blok dan lokasi replika |
| `hdfs dfsadmin -report` | Laporan status seluruh cluster |
| `hdfs dfsadmin -saveNamespace` | Paksa NameNode menyimpan fsimage baru |
| `hdfs --daemon stop/start namenode` | Stop atau start NameNode (di master) |
| `hdfs --daemon start secondarynamenode` | Start Secondary NameNode |
| `yarn node -list` | Lihat daftar NodeManager |
| `hadoop jar <jar> wordcount <in> <out>` | Jalankan job MapReduce contoh |
| `hdfs dfs -ls -R /tmp/logs/<user>/logs/` | Lihat log YARN yang sudah diagregasi |

## Ringkasan Skrip

| Skrip | Jalankan di | Untuk |
|-------|-------------|-------|
| `9-tugas1-kumpulkan-kata.sh` | Worker | Tugas 11 varian A: 52 file .txt kata, total 10,17 GiB |
| `9b-tugas1-file-besar-kata.sh` | Worker | Tugas 11 varian B: 1 file .txt kata, 10,03 GiB, di-stream ke HDFS |
| `10-tugas2-uji-konsistensi.sh` | Worker | Tugas 12: uji konsistensi ubah isi file |
| `11-tugas3-turnover-namenode.sh` | Master | Tugas 13: turnover NameNode dan 2NN (`status` / `repair` / `promote` / `failback`) |
| `12-tugas4-aktifkan-log-aggregation.sh` | Master | Tugas 14: aktifkan log aggregation |
| `13-tugas4-verifikasi-log.sh` | Worker | Tugas 14: verifikasi log aggregation |

---

*Panduan praktikum ini disusun untuk keperluan laporan dan presentasi mata kuliah Big Data Analysis.*
