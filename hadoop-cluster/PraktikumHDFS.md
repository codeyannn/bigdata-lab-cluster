# Panduan Praktikum HDFS & MongoDB
**Mata Kuliah:** Big Data Analysis  
**Nama:** Maulana  
**Cluster:** 18 PC (1 Master 192.168.110.201, 17 Worker .202-.218)  
**Hadoop:** 3.5.0  

---

## TUGAS 1 — Cara Berbagi Blok di HDFS

### Konsep Dasar
HDFS memecah setiap file menjadi **blok-blok kecil** (default 128 MB per blok).
Blok-blok ini kemudian **disebarkan (distributed)** ke berbagai DataNode secara otomatis.
Tujuannya agar satu file besar bisa disimpan oleh banyak PC sekaligus, dan bisa diproses secara paralel.

Analogi: Bayangkan sebuah buku tebal dipotong menjadi bab-bab, lalu setiap bab disimpan di lemari berbeda.

### Langkah Praktik

**1. Buat direktori di HDFS:**
```bash
hdfs dfs -mkdir -p /praktikum/data
```

**2. Upload file ke HDFS (contoh pakai file kecil dulu):**
```bash
# Buat file contoh dulu di lokal
echo "Ini adalah data praktikum Big Data Hadoop HDFS" > /tmp/contoh.txt

# Upload ke HDFS
hdfs dfs -put /tmp/contoh.txt /praktikum/data/

# Konfirmasi berhasil
hdfs dfs -ls /praktikum/data/
```

**3. Lihat informasi blok file:**
```bash
hdfs fsck /praktikum/data/contoh.txt -files -blocks -locations
```

Output yang akan muncul menunjukkan file dipecah menjadi berapa blok dan di DataNode mana saja setiap blok disimpan.

### Mengubah Ukuran Blok (Opsional - untuk demonstrasi)
Edit file `hdfs-site.xml` di Master:
```xml
<property>
  <name>dfs.blocksize</name>
  <value>67108864</value>  <!-- 64 MB, default 128 MB -->
</property>
```
Ukuran blok ini hanya berlaku untuk file yang di-upload SETELAH konfigurasi diubah.

---

## TUGAS 2 — Mencari Peletakan Blok (Block Location)

### Konsep Dasar
NameNode bertindak sebagai "peta" yang menyimpan informasi: blok mana ada di DataNode mana.
DataNode hanya menyimpan data mentahnya saja. Tanpa NameNode, data tidak bisa ditemukan.

### Cara Melihat Lokasi Blok

**Metode 1 — Via Command Line (paling detail):**
```bash
# Ganti /praktikum/data/contoh.txt dengan path file kamu
hdfs fsck /praktikum/data/contoh.txt -files -blocks -locations
```
Dari output ini kamu bisa melihat:
- Total jumlah blok
- ID setiap blok (Block ID)
- IP DataNode tempat setiap blok disimpan (beserta replikasinya)

**Metode 2 — Via Web UI (lebih visual):**
1. Buka browser, masuk ke: `http://192.168.110.201:9870`
2. Klik menu **Utilities** → **Browse the file system**
3. Navigasi ke `/praktikum/data/contoh.txt`
4. Klik nama file → klik salah satu blok → akan terlihat lokasi replikasi di DataNode mana

**Metode 3 — Cek isi fisik di DataNode:**
```bash
# SSH ke salah satu worker, cari folder penyimpanan DataNode
ssh bigdata2026@192.168.110.202 "find /opt/hadoop/dfs/data -name 'blk_*' | head -5"
```
File dengan nama `blk_XXXXXXXXX` adalah blok data fisik yang tersimpan di DataNode tersebut.

---

## TUGAS 3 — Cara Menyimpan File di HDFS

### Konsep Dasar
HDFS bukan sistem file biasa. Kamu tidak bisa double-click untuk menyimpan file ke HDFS.
Semua operasi dilakukan via perintah `hdfs dfs` atau bisa juga via API.

### Perintah-Perintah Dasar

**Upload file dari lokal ke HDFS:**
```bash
# Sintaks: hdfs dfs -put [file-lokal] [path-hdfs]
hdfs dfs -put /tmp/contoh.txt /praktikum/data/

# Alternatif (sama fungsinya):
hdfs dfs -copyFromLocal /tmp/contoh.txt /praktikum/data/
```

**Download file dari HDFS ke lokal:**
```bash
# Sintaks: hdfs dfs -get [path-hdfs] [path-lokal]
hdfs dfs -get /praktikum/data/contoh.txt /tmp/hasil.txt
```

**Membuat direktori di HDFS:**
```bash
hdfs dfs -mkdir -p /praktikum/folder-baru
```

**Melihat isi direktori:**
```bash
hdfs dfs -ls /praktikum/
```

**Melihat isi file langsung dari HDFS:**
```bash
hdfs dfs -cat /praktikum/data/contoh.txt
```

**Menghapus file dari HDFS:**
```bash
hdfs dfs -rm /praktikum/data/contoh.txt
# Hapus direktori beserta isinya:
hdfs dfs -rm -r /praktikum/
```

**Melihat ukuran file:**
```bash
hdfs dfs -du -h /praktikum/data/
```

---

## TUGAS 4 — Cara Mengubah Settingan Replikasi di HDFS

### Konsep Dasar
Replikasi (dfs.replication) adalah berapa kali setiap blok data digandakan ke DataNode yang berbeda.
Default di cluster kita adalah 3x. Artinya setiap blok disimpan di 3 DataNode berbeda.

### File yang Perlu Diubah
**File:** `/opt/hadoop/etc/hadoop/hdfs-site.xml`  
**Lokasi:** Di PC Master, lalu didistribusikan ke semua Worker.

### Cara Mengubah Replikasi Default (Global - untuk semua file baru)

**1. Edit hdfs-site.xml di Master:**
```bash
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
```

Ubah nilai property berikut:
```xml
<property>
  <name>dfs.replication</name>
  <value>2</value>  <!-- Ubah dari 3 menjadi 2, atau sesuai kebutuhan -->
</property>
```

**2. Distribusikan config baru ke semua Worker:**
```bash
for i in $(seq 202 218); do
  scp /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/
done
```

**3. Restart HDFS agar perubahan berlaku:**
```bash
/opt/hadoop/sbin/stop-dfs.sh
/opt/hadoop/sbin/start-dfs.sh
```

### Cara Mengubah Replikasi untuk File Tertentu (Tanpa Restart)
```bash
# Ubah replikasi file tertentu menjadi 2x
hdfs dfs -setrep -w 2 /praktikum/data/contoh.txt

# Ubah replikasi seluruh direktori secara rekursif
hdfs dfs -setrep -w 2 -R /praktikum/
```

Flag `-w` artinya "wait" — tunggu sampai proses replikasi benar-benar selesai sebelum perintah kembali ke prompt.

### Verifikasi:
```bash
hdfs fsck /praktikum/data/contoh.txt | grep "Replication"
```

---

## TUGAS 5 — Cara Membuat Secondary NameNode

### Konsep Dasar
Secondary NameNode (2NN) BUKAN backup NameNode. Banyak orang salah paham soal ini.
Fungsi 2NN adalah sebagai **Checkpoint Node** — ia secara berkala menggabungkan:
- **fsimage** (snapshot metadata HDFS terakhir) +
- **edits log** (catatan perubahan setelah snapshot terakhir)
menjadi fsimage baru. Ini mencegah edits log membengkak terlalu besar.

Di cluster kita, Secondary NameNode sudah berjalan di Master Node secara default.
Tapi pada cluster produksi besar, biasanya diletakkan di PC terpisah.

### Memindahkan Secondary NameNode ke PC Lain (Misal ke .219)

**1. Edit file `hdfs-site.xml` di Master:**
```bash
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
```

Tambahkan property berikut:
```xml
<property>
  <name>dfs.namenode.secondary.http-address</name>
  <value>192.168.110.219:9868</value>
</property>
```

**2. Edit file `masters` (jika ada) atau buat file baru:**
```bash
echo "192.168.110.219" > /opt/hadoop/etc/hadoop/masters
```

**3. Distribusikan config ke semua node:**
```bash
for i in $(seq 202 218); do
  scp /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/
done
```

**4. Restart HDFS:**
```bash
/opt/hadoop/sbin/stop-dfs.sh
/opt/hadoop/sbin/start-dfs.sh
```

**5. Verifikasi 2NN berjalan di .202:**
```bash
ssh bigdata2026@192.168.110.219 "jps | grep SecondaryNameNode"
# Harus muncul: XXXXX SecondaryNameNode
```

### Melihat Status Secondary NameNode:
Akses Web UI-nya di browser: `http://192.168.110.219:9868`

---

## TUGAS 6 — Mengganti NameNode dari Secondary NameNode (Manual Failover)

### PERINGATAN PENTING
Ini adalah prosedur darurat yang dilakukan ketika NameNode utama MATI secara tidak terduga.
Proses ini tidak bisa sepenuhnya otomatis tanpa Hadoop HA (High Availability) + ZooKeeper.
Yang kita lakukan di sini adalah **manual recovery** menggunakan checkpoint dari 2NN.

### File yang Terlibat
- `fsimage` — Snapshot metadata HDFS (ada di NameNode DAN Secondary NameNode)
- `edits` — Log perubahan terbaru (HANYA ada di NameNode)
- **Path di NameNode:** `/opt/hadoop/dfs/name/current/`
- **Path di 2NN:** `/opt/hadoop/dfs/namesecondary/current/`

### Prosedur Manual Recovery

> [!WARNING]
> JANGAN jalankan langkah 1-4 di bawah ini kalau NameNode .201 masih hidup dan normal.
> Perintah `scp` di bawah hanya untuk simulasi darurat saat .201 MATI total.
> Menyalin fsimage ke folder NameNode yang masih aktif bisa merusak metadata HDFS.

**Skenario:** NameNode di .201 mati, kita akan promosi data 2NN ke NameNode baru.

**0. Diagnosis dulu — kenapa error `No such file or directory` (wajib dibaca):**
```bash
# Cek apakah SecondaryNameNode benar-benar berjalan di .219
ssh bigdata2026@192.168.110.219 "jps | grep -i secondary"
# Harus muncul SecondaryNameNode. Kalau kosong, berarti 2NN belum start,
# maka folder checkpoint memang belum ada — wajar error scp.

# Cek di mana 2NN sebenarnya menyimpan checkpoint
# Karena hdfs-site.xml kita TIDAK set dfs.namenode.checkpoint.dir,
# Hadoop memakai default: /opt/hadoop/tmp/dfs/namesecondary (BUKAN /opt/hadoop/dfs/namesecondary)
ssh bigdata2026@192.168.110.219 "ls -la /opt/hadoop/dfs/ 2>&1; echo '---'; ls -la /opt/hadoop/tmp/dfs/namesecondary/current/ 2>&1"
```

**1. Salin checkpoint dari Secondary NameNode ke calon NameNode baru:**
```bash
# Di PC Master (atau PC yang akan jadi NameNode baru)
# Gunakan path ASLI hasil diagnosis di atas (umumnya di bawah /tmp), bukan path asumsi
# Cek dulu mana yang ada, lalu salin dari situ:
ssh bigdata2026@192.168.110.219 "ls /opt/hadoop/tmp/dfs/namesecondary/current/"

# Salin fsimage dari Secondary NameNode (path yang benar)
scp -r bigdata2026@192.168.110.219:/opt/hadoop/tmp/dfs/namesecondary/current/* \
    /opt/hadoop/dfs/name/current/
# Jika kamu sudah eksplisit set dfs.namenode.checkpoint.dir ke
# file:///opt/hadoop/dfs/namesecondary, barulah path lama ini berlaku:
# scp -r bigdata2026@192.168.110.219:/opt/hadoop/dfs/namesecondary/current/* /opt/hadoop/dfs/name/current/
```

**2. Ganti nama file edits_inprogress menjadi edits:**
```bash
# Masuk ke folder metadata NameNode
cd /opt/hadoop/dfs/name/current/
ls -la  # Lihat isi folder

# Jika ada file edits_inprogress, rename
mv edits_inprogress_* edits_0000000000000000001
```

**3. Edit core-site.xml jika NameNode pindah ke PC lain:**
```xml
<property>
  <name>fs.defaultFS</name>
  <value>hdfs://192.168.110.219:9000</value>  <!-- IP baru NameNode -->
</property>
```

**4. Distribusikan config dan start NameNode di lokasi baru:**
```bash
for i in $(seq 202 218); do
  scp /opt/hadoop/etc/hadoop/core-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/
done
hdfs namenode  # Jalankan NameNode tanpa -format
```


### Setup PC .219 sebagai Secondary NameNode (Dari Awal)

Karena PC .219 baru diinstall Ubuntu dan Java 17, ikuti tahap-tahap berikut dari **PC Master**.

**Tahap 1 — Setup SSH Passwordless dari Master ke .219:**
```bash
# Copy SSH key master ke PC .219 (akan diminta password sekali saja)
ssh-copy-id -o StrictHostKeyChecking=accept-new bigdata2026@192.168.110.219

# Test — harusnya langsung masuk tanpa password
ssh bigdata2026@192.168.110.219 "echo 'SSH OK'"
```

**Tahap 2 — Install Hadoop di PC .219:**
```bash
# Kirim tarball Hadoop yang sudah ada di Master (tidak perlu download ulang)
scp ~/Downloads/lab-cluster-18pc/hadoop-3.5.0.tar.gz bigdata2026@192.168.110.219:/tmp/

# SSH ke .219 dan install
ssh bigdata2026@192.168.110.219 "
  sudo tar -xzf /tmp/hadoop-3.5.0.tar.gz -C /opt/ && \
  sudo mv /opt/hadoop-3.5.0 /opt/hadoop && \
  sudo chown -R bigdata2026:bigdata2026 /opt/hadoop && \
  echo 'Hadoop install OK'
"
```

**Tahap 3 — Push Config Hadoop dari Master ke .219:**
```bash
# Kirim semua file konfigurasi Hadoop
scp /opt/hadoop/etc/hadoop/core-site.xml \
    /opt/hadoop/etc/hadoop/hdfs-site.xml \
    /opt/hadoop/etc/hadoop/mapred-site.xml \
    /opt/hadoop/etc/hadoop/yarn-site.xml \
    /opt/hadoop/etc/hadoop/workers \
    /opt/hadoop/etc/hadoop/hadoop-env.sh \
    bigdata2026@192.168.110.219:/opt/hadoop/etc/hadoop/

# Verifikasi JAVA_HOME sudah ada di .219
ssh bigdata2026@192.168.110.219 "grep JAVA_HOME /opt/hadoop/etc/hadoop/hadoop-env.sh"
```

Kalau output tidak ada `export JAVA_HOME=...`, jalankan ini:
```bash
ssh bigdata2026@192.168.110.219 \
  "echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64' >> /opt/hadoop/etc/hadoop/hadoop-env.sh"
```

**Tahap 4 — Fix /etc/hosts di .219:**
```bash
# Tambahkan mapping hostname Master di .219
ssh bigdata2026@192.168.110.219 \
  "grep -q 'bigdata2026-HP-ProOne' /etc/hosts || \
   echo '192.168.110.201 bigdata2026-HP-ProOne-400-G6-24-All-in-One-PC' | sudo tee -a /etc/hosts"

# Hapus baris 127.0.1.1 yang bisa menimpa hostname master
ssh bigdata2026@192.168.110.219 \
  "sudo sed -i '/127.0.1.1.*bigdata2026-HP-ProOne/d' /etc/hosts"

# Verifikasi hasilnya
ssh bigdata2026@192.168.110.219 "cat /etc/hosts | grep bigdata2026"
```

**Tahap 5 — Set .219 sebagai Secondary NameNode di Config Master:**

Edit `hdfs-site.xml` di Master:
```bash
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
```

Tambahkan property berikut di dalam tag `<configuration>`:
```xml
<property>
  <name>dfs.namenode.secondary.http-address</name>
  <value>192.168.110.219:9868</value>
</property>
<property>
  <name>dfs.namenode.secondary.https-address</name>
  <value>192.168.110.219:9869</value>
</property>
<!-- Opsional tapi disarankan: kunci path checkpoint agar tidak menebak-nebak -->
<!-- Tanpa ini, 2NN memakai default /opt/hadoop/tmp/dfs/namesecondary -->
<property>
  <name>dfs.namenode.checkpoint.dir</name>
  <value>file:///opt/hadoop/dfs/namesecondary</value>
</property>
```

Lalu distribusikan config yang sudah diupdate ke .219:
```bash
scp /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.219:/opt/hadoop/etc/hadoop/
```

**Tahap 6 — Start Secondary NameNode di .219:**
```bash
# Jalankan SecondaryNameNode di .219
ssh bigdata2026@192.168.110.219 "/opt/hadoop/bin/hdfs --daemon start secondarynamenode"

# Verifikasi proses berjalan
ssh bigdata2026@192.168.110.219 "jps"
# Harus muncul: XXXXX SecondaryNameNode
```

**Verifikasi Akhir:**
```bash
# Cek dari Master
curl -s http://192.168.110.219:9868 | grep -i "secondary"

# Atau buka di browser: http://192.168.110.219:9868
```
Jika Web UI Secondary NameNode terbuka di browser → **setup berhasil!**
### Catatan untuk Dosen
Untuk cluster produksi modern, disarankan menggunakan **Hadoop HA (High Availability)** dengan ZooKeeper agar failover bisa terjadi otomatis dalam hitungan detik. Prosedur manual di atas hanya untuk pembelajaran konsep dasar.

---

## TUGAS 7 — Bukti Data Sudah Terduplikasi

### Cara Membuktikan Replikasi Berjalan

**Metode 1 — fsck (paling lengkap):**
```bash
hdfs fsck /praktikum/data/contoh.txt -files -blocks -locations
```

Cari bagian output seperti ini:
```
0. BP-XXXXXXX:192.168.110.210:9866:blk_XXXXXXXXXX_YYYY len=47 Live_repl=3
   [DatanodeInfoWithStorage[192.168.110.203:9866,...],
    DatanodeInfoWithStorage[192.168.110.207:9866,...],
    DatanodeInfoWithStorage[192.168.110.212:9866,...]]
```
`Live_repl=3` membuktikan blok ini tersimpan di **3 DataNode berbeda**.

**Metode 2 — Via Web UI:**
1. Buka `http://192.168.110.201:9870`
2. Menu **Utilities** → **Browse the file system**
3. Klik nama file → klik ID blok
4. Akan terlihat daftar DataNode yang menyimpan blok tersebut

**Metode 3 — Cek fisik di beberapa DataNode:**
```bash
# Dapatkan Block ID dari fsck dulu, misal blk_1073741825
BLOCK_ID="blk_1073741825"

# Cari di beberapa Worker apakah blok itu ada
for i in 202 203 204 205 206; do
  RESULT=$(ssh -n bigdata2026@192.168.110.$i "find /opt/hadoop/dfs/data -name '${BLOCK_ID}' 2>/dev/null")
  if [ -n "$RESULT" ]; then
    echo "DITEMUKAN di 192.168.110.$i: $RESULT"
  fi
done
```
Kalau blok yang sama ditemukan di 3 PC berbeda → **replikasi terbukti berhasil!**

---

## TUGAS 8 — Cabut LAN DataNode, Cek Data Masih Bisa Diakses

### Konsep yang Didemonstrasikan
Ini adalah demonstrasi **Fault Tolerance** — keunggulan utama HDFS.
Karena setiap blok direplikasi ke 3 DataNode berbeda, jika 1 DataNode mati, NameNode
akan otomatis mengalihkan pembacaan data ke replika di DataNode lain.

### Persiapan Sebelum Mencabut Kabel

**1. Upload file uji terlebih dahulu:**
```bash
# Buat file yang cukup besar agar tersebar ke banyak DataNode
dd if=/dev/urandom bs=1M count=256 | base64 > /tmp/file_uji_256mb.txt
hdfs dfs -put /tmp/file_uji_256mb.txt /praktikum/data/
```

**2. Catat di DataNode mana saja file itu tersimpan:**
```bash
hdfs fsck /praktikum/data/file_uji_256mb.txt -files -blocks -locations 2>/dev/null | grep "DatanodeInfoWithStorage"
```
**Catat beberapa IP DataNode yang menyimpan blok file ini** (misalnya .205, .209, .214).

**3. Cek HDFS normal dan bisa dibaca:**
```bash
hdfs dfs -cat /praktikum/data/file_uji_256mb.txt | head -5
# Pastikan ada output
```

### Prosedur Mencabut LAN

**4. Pergi ke salah satu PC Worker** yang tadi terdeteksi menyimpan blok file (misal PC .205).
   Cabut kabel LAN dari PC tersebut.

**5. Kembali ke PC Master, pantau status DataNode:**
```bash
# Tunggu sekitar 30-60 detik agar NameNode mendeteksi node mati
watch -n5 "hdfs dfsadmin -report | grep -E 'Live|Dead datanodes'"
```
Setelah beberapa saat akan muncul: `Dead datanodes (1):` — NameNode mendeteksi 1 node mati.

**6. Bukti data MASIH bisa diakses meskipun 1 DataNode mati:**
```bash
hdfs dfs -cat /praktikum/data/file_uji_256mb.txt | head -5
# Data masih bisa dibaca! HDFS otomatis pakai replika di DataNode lain.
```

**7. Lihat status cluster di Web UI:**
Buka `http://192.168.110.201:9870` — akan terlihat 1 node berwarna merah (dead).
HDFS sekarang otomatis melakukan **re-replication** di DataNode lain agar tetap 3 replika.

**8. Pasang kembali kabel LAN dan verifikasi:**
```bash
# Tunggu DataNode kembali online
watch -n5 "hdfs dfsadmin -report | grep 'Live datanodes'"
# Setelah online, cluster kembali normal
```

---

## TUGAS 9 — Upload File Besar (10-100 GB) ke HDFS

### Konsep
File besar adalah keunggulan HDFS. Semakin besar file, semakin jelas terlihat bagaimana
HDFS memecahnya menjadi banyak blok yang tersebar ke banyak DataNode.

### Cara Membuat File Besar dari README (Metode Penggabungan)

**Metode 1 — Loop dari file README yang ada:**
```bash
# Cari file README di Hadoop
find /opt/hadoop -name "README*" -o -name "*.txt" | head -5

# Gabungkan berulang sampai ukuran yang diinginkan
# Contoh membuat file ~10 GB
TARGET_FILE="/tmp/bigfile_10gb.txt"
SOURCE="/opt/hadoop/NOTICE.txt"  # Atau file teks lain yang ada

# Loop sampai ukuran mencapai 10 GB
while [ $(du -b "$TARGET_FILE" 2>/dev/null | cut -f1) -lt 10737418240 ]; do
  cat "$SOURCE" >> "$TARGET_FILE"
done

echo "Ukuran file: $(du -h $TARGET_FILE)"
```

**Metode 2 — Generate data dummy (lebih cepat):**
```bash
# Generate file 10 GB dengan data acak (cepat, tapi isinya binary)
dd if=/dev/urandom of=/tmp/bigfile_10gb.bin bs=1M count=10240
# count=10240 = 10240 MB = 10 GB

# Atau gunakan /dev/zero untuk file berisi nol (lebih cepat):
dd if=/dev/zero of=/tmp/bigfile_10gb.bin bs=1M count=10240
```

**Metode 3 — Generate file teks besar dari log sistem:**
```bash
# Gabungkan semua log sistem
sudo find /var/log -name "*.log" -exec cat {} \; > /tmp/all_logs.txt 2>/dev/null

# Replikasi sampai 10 GB
for i in $(seq 1 1000); do
  cat /tmp/all_logs.txt >> /tmp/bigfile_10gb.txt
  SIZE=$(du -m /tmp/bigfile_10gb.txt | cut -f1)
  echo "Ukuran sekarang: ${SIZE} MB"
  [ $SIZE -ge 10240 ] && break
done
```

### Upload File Besar ke HDFS:
```bash
# Upload (proses ini butuh beberapa menit tergantung ukuran)
time hdfs dfs -put /tmp/bigfile_10gb.bin /praktikum/data/bigfile_10gb.bin

# Verifikasi berhasil diupload
hdfs dfs -ls -h /praktikum/data/
```

### Lihat Bagaimana HDFS Memecah File Besar:
```bash
hdfs fsck /praktikum/data/bigfile_10gb.bin -files -blocks -locations 2>/dev/null | head -50
```
Kamu akan melihat file 10 GB dipecah menjadi banyak blok 128 MB, masing-masing tersebar di DataNode berbeda.

---

## TUGAS 10 — Install MongoDB di Cluster

### Konsep
MongoDB adalah database NoSQL berbasis dokumen (JSON/BSON). Berbeda dengan Hadoop yang untuk
batch processing data sangat besar, MongoDB cocok untuk data yang perlu diakses secara real-time.
Di ekosistem Big Data, keduanya sering digunakan bersama.

### Instalasi MongoDB di Master Node (192.168.110.201)

**1. Tambahkan repository MongoDB resmi:**
```bash
# Install dependencies
sudo apt install -y gnupg curl

# Import MongoDB public GPG key
curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | \
  sudo gpg -o /usr/share/keyrings/mongodb-server-8.0.gpg --dearmor

# Tambahkan repository ke sources list
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] \
  https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" | \
  sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list
```

**2. Install MongoDB:**
```bash
sudo apt update
sudo apt install -y mongodb-org
```

**3. Jalankan MongoDB:**
```bash
sudo systemctl start mongod
sudo systemctl enable mongod   # Auto-start saat boot
sudo systemctl status mongod   # Cek status
```

**4. Verifikasi instalasi:**
```bash
mongosh   # Masuk ke MongoDB shell
# Akan muncul prompt: test>

# Di dalam mongosh, coba perintah dasar:
show dbs         # Lihat semua database
use praktikum    # Buat/pilih database
db.mahasiswa.insertOne({ nama: "Maulana", prodi: "Ilmu Komputer", semester: 5 })
db.mahasiswa.find()  # Lihat data
exit
```

**5. Verifikasi versi:**
```bash
mongod --version
```

### Mengakses MongoDB dari Worker Node (Opsional)

**1. Izinkan koneksi dari luar localhost:**
```bash
sudo nano /etc/mongod.conf
```
Ubah bagian `net`:
```yaml
net:
  port: 27017
  bindIp: 0.0.0.0   # Ubah dari 127.0.0.1
```

**2. Restart MongoDB:**
```bash
sudo systemctl restart mongod
```

**3. Test koneksi dari Worker:**
```bash
# Di PC Worker mana saja
mongosh --host 192.168.110.201 --port 27017
```

---

## Ringkasan Perintah Penting

| Perintah | Fungsi |
|----------|--------|
| `hdfs dfs -put [src] [dst]` | Upload file ke HDFS |
| `hdfs dfs -get [src] [dst]` | Download file dari HDFS |
| `hdfs dfs -ls [path]` | Lihat isi direktori HDFS |
| `hdfs dfs -cat [path]` | Baca isi file HDFS |
| `hdfs dfs -rm [path]` | Hapus file dari HDFS |
| `hdfs fsck [path] -files -blocks -locations` | Lihat detail blok & lokasi |
| `hdfs dfs -setrep -w 2 [path]` | Ubah replikasi file tertentu |
| `hdfs dfsadmin -report` | Laporan status seluruh cluster |
| `hdfs dfsadmin -safemode leave` | Keluar dari safe mode |

---

*Panduan praktikum ini disusun untuk keperluan laporan dan presentasi mata kuliah Big Data Analysis.*



