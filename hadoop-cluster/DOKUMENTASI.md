# Dokumentasi Praktikum HDFS — Cluster 18 PC

Dokumentasi hasil pengerjaan tiap nomor tugas pada `PraktikumHDFS.md`.
Cluster: 1 Master `192.168.110.201` + 17 Worker `.202-.218`, Hadoop 3.5.0, replikasi 3.

**Nama:** Maulana
**Mata Kuliah:** Big Data Analysis

Tiap bagian memuat: konsep, command yang dijalankan, screenshot bukti, lalu analisis outputnya.

---

## TUGAS 1 — Cara Berbagi Blok di HDFS

### Konsep
HDFS memecah file menjadi blok kecil (default 128 MB) lalu menyebarkannya ke banyak DataNode.
Tujuannya agar file besar bisa disimpan dan diproses paralel.

### Command yang dijalankan

```bash
# Lihat konfigurasi ukuran blok saat ini
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
```

Property yang diatur:

```xml
<property>
  <name>dfs.blocksize</name>
  <value>134217728</value>
</property>
```

### Screenshot

![Konfigurasi dfs.blocksize di hdfs-site.xml](tugas-1-ukuran-blok.png)

### Analisis Output

`134217728` adalah nilai default HDFS dalam satuan **byte**.

```
134217728 byte ÷ 1024 = 131072 KB
131072 KB ÷ 1024 = 128 MB
```

Jadi `134217728` = **128 MB**. Ini bukan angka acak, melainkan konversi dari 128 MiB ke byte.

Nilai ini kemudian muncul konsisten di Web UI pada kolom **Block Size** (lihat `tugas-9-listing-10gb.png`), yang membuktikan konfigurasi benar-benar dibaca oleh NameNode, bukan sekadar tersimpan di file.

Dampak konfigurasi ini terlihat di Tugas 9: file 10 GB terbagi tepat **80 blok**, karena `10 GiB ÷ 128 MiB = 80`.

Untuk mencoba nilai lain, misal 64 MB: `67108864` byte (`67108864 ÷ 1048576 = 64`). Perlu diingat, `dfs.blocksize` hanya berlaku untuk file yang di-upload **setelah** konfigurasi diubah.

> Catatan: ada 4 screenshot lain dengan isi identik (`duplikat-ukuran-blok-1.png` sampai `duplikat-ukuran-blok-4.png`) dari percobaan bolak-balik saat ajusteur. Yang dipakai di atas adalah versi final.

---

## TUGAS 2 — Mencari Peletakan Blok (Block Location)

### Konsep
NameNode menyimpan peta: blok mana ada di DataNode mana. NameNode tidak menyimpan data, hanya indeksnya.

### Cara yang dipakai
Lewat **Web UI** `http://192.168.110.201:9870` → menu **Utilities** → **Browse the file system** → klik nama file.

### Screenshot

![Blok smoke-test.txt beserta lokasi replikasi](tugas-2-lokasi-blok-ui.png)

### Analisis Output

Informasi yang terbaca pada dialog **File information - smoke-test.txt**:

| Field | Nilai | Artinya |
|---|---|---|
| Block ID | `1073741825` | Nomor unik blok, selalu kelipatan 1024 |
| Block Pool ID | `BP-1195512298-...` | Kelompok blok milik satu Namenode |
| Generation Stamp | `1001` | Versi metadata, naik tiap file diubah |
| Size | `16` | Ukuran blok dalam byte |
| Availability | `pc207`, `pc215`, `pc213` | Tiga DataNode berbeda yang menyimpan blok ini |

**Pembacaan Block ID:** `1073741825 = 1024 × 1048577 + 1`. Semua ID blok HDFS selalu dimulai dari kelipatan 1024 (`1073741824`) lalu bertambah satu per blok. Jadi blok `.219`-an berikutnya akan `1073742824`, dan seterusnya.

**Pembacaan Size:** file ini hanya 16 byte, jauh di bawah batas blok 128 MB. Artinya file kecil **tidak dipecah** — ia hanya jadi satu blok. Tapi blok kecil itu tetap direplikasi 3x, karena replikasi berlaku per blok tanpa memandang besar atau kecil file. Inilah yang terlihat di Availability: `pc207`, `pc215`, `pc213` — tiga PC berbeda.

**Kenapa tiga PC?** HDFS memilih DataNode berdasarkan lokasi rack. Semua PC di lab ini berada di satu rack, jadi HDFS tetap memilih tiga node berbeda agar minimal dua di antaranya tetap hidup bila satu server mati.

Untuk versi terminal yang lebih detail:

```bash
hdfs fsck /praktikum/data/contoh.txt -files -blocks -locations
```

---

## TUGAS 3 — Cara Menyimpan File di HDFS

### Konsep
HDFS bukan sistem file biasa. Tidak ada `double-click`; semua operasi lewat perintah `hdfs dfs`.

### Command yang tersedia

```bash
hdfs dfs -mkdir -p /praktikum/data                    # Buat direktori
hdfs dfs -put /tmp/contoh.txt /praktikum/data/        # Upload
hdfs dfs -copyFromLocal /tmp/contoh.txt /praktikum/   # Alternatif upload
hdfs dfs -get /praktikum/data/contoh.txt /tmp/hasil.txt  # Download
hdfs dfs -ls /praktikum/                              # Lihat isi direktori
hdfs dfs -cat /praktikum/data/contoh.txt              # Baca isi file
hdfs dfs -du -h /praktikum/data/                      # Lihat ukuran
hdfs dfs -rm /praktikum/data/contoh.txt               # Hapus file
hdfs dfs -rm -r /praktikum/                           # Hapus direktori + isinya
```

### Screenshot

![Listing /praktikum/data menampilkan dua file](tugas-9-listing-10gb.png)

### Analisis Output

Direktori `/praktikum/data` berisi dua entri:

* `contoh.txt` — 47 B, dibuat 16:31
* `bigfile_10gb.bin` — 10 GB, dibuat 17:19

Kolom **Owner** `bigdata2026` sesuai user lab, dan **Group** `supergroup` adalah group default yang otomatis dibuat HDFS.

Kolom **Permission** `-rw-r--r--` dibaca per bagian: `r` untuk owner (baca), `w` untuk owner (tulis), lalu `r--` untuk group dan `r--` untuk lainnya. Artinya semua user bisa membaca, hanya owner yang bisa mengubah.

### Catatan kejujuran laporan
Screenshot yang tersedia memperlihatkan **hasil akhir** file sudah berada di HDFS (lewat Web UI), bukan terminal yang menunjukkan output `hdfs dfs -put` berhasil. Bukti `-put` yang sukses ada di `tugas-9-dd-put-10gb.png` untuk file 10 GB. Untuk file kecil `contoh.txt`, proses upload-nya tidak sempat difoto.

---

## TUGAS 4 — Mengubah Settingan Replikasi

### Status: belum ada screenshot

Bagian ini belum dikerjakan secara visual, jadi dokumentasi hanya berupa procedure.

### Konsep
`dfs.replication` menentukan berapa kali setiap blok digandakan ke DataNode berbeda. Di cluster ini nilainya 3.

### Command yang seharusnya dijalankan

```bash
# 1. Ubah default replikasi global di hdfs-site.xml Master
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
#    ubah <value>3</value> menjadi <value>2</value>

# 2. Distribusikan ke semua worker
for i in $(seq 202 218); do
  scp /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/
done

# 3. Restart HDFS agar berlaku
/opt/hadoop/sbin/stop-dfs.sh
/opt/hadoop/sbin/start-dfs.sh
```

### Alternatif tanpa restart (lebih aman untuk praktikum)

```bash
# Ubah replikasi satu file menjadi 2x, tunggu proses selesai
hdfs dfs -setrep -w 2 /praktikum/data/contoh.txt

# Ubah replikasi seluruh direktori secara rekursif
hdfs dfs -setrep -w 2 -R /praktikum/
```

Flag `-w` berarti *wait* — perintah baru kembali ke prompt setelah replikasi benar-benar selesai. Verifikasi:

```bash
hdfs fsck /praktikum/data/contoh.txt | grep "Replication"
```

> Metode `-setrep` lebih disarankan untuk demo karena tidak perlu menyentuh config inti cluster.

---

## TUGAS 5 — Membuat Secondary NameNode

### Konsep
Secondary NameNode (2NN) **bukan** backup NameNode. Banyak orang salah paham ini.

Fungsinya sebagai **Checkpoint Node**: secara berkala menggabungkan `fsimage` (snapshot metadata terakhir) dengan `edits log` (catatan perubahan setelah snapshot) menjadi `fsimage` baru. Tujuannya mencegah `edits log` membengkak.

### Bukti: konfigurasi 2NN sudah masuk di cluster

Property berikut sudah tertulis di `hdfs-site.xml` Master, terlihat langsung pada screenshot di `tugas-1-ukuran-blok.png`:

```xml
<property>
  <name>dfs.namenode.secondary.http-address</name>
  <value>192.168.110.219:9868</value>
</property>
```

Nilai `192.168.110.219:9868` adalah PC di luar range worker `.202-.218`, dipakai khusus sebagai Secondary NameNode.

### Command setup Secondary NameNode di `.219`

```bash
# 1. Pastikan SSH passwordless dari Master
ssh-copy-id -o StrictHostKeyChecking=accept-new bigdata2026@192.168.110.219
ssh bigdata2026@192.168.110.219 "echo 'SSH OK'"

# 2. Kirim tarball Hadoop dari Master (tidak perlu download ulang)
scp ~/Downloads/lab-cluster-18pc/hadoop-3.5.0.tar.gz bigdata2026@192.168.110.219:/tmp/
ssh bigdata2026@192.168.110.219 "
  sudo tar -xzf /tmp/hadoop-3.5.0.tar.gz -C /opt/ && \
  sudo mv /opt/hadoop-3.5.0 /opt/hadoop && \
  sudo chown -R bigdata2026:bigdata2026 /opt/hadoop
"

# 3. Push seluruh konfigurasi Hadoop
scp /opt/hadoop/etc/hadoop/{core-site,hdfs-site,mapred-site,yarn}-site.xml \
    /opt/hadoop/etc/hadoop/workers \
    bigdata2026@192.168.110.219:/opt/hadoop/etc/hadoop/

# 4. Pastikan JAVA_HOME terisi di .219
ssh bigdata2026@192.168.110.219 "grep JAVA_HOME /opt/hadoop/etc/hadoop/hadoop-env.sh"

# 5. Start Secondary NameNode
ssh bigdata2026@192.168.110.219 "/opt/hadoop/bin/hdfs --daemon start secondarynamenode"

# 6. Verifikasi proses
ssh bigdata2026@192.168.110.219 "jps"
# Har muncul: 32247 SecondaryNameNode
```

### Hasil verifikasi di lab

```bash
$ ssh bigdata2026@192.168.110.219 "jps | grep -i secondary"
32247 SecondaryNameNode

$ ssh bigdata2026@192.168.110.219 "ls -la /opt/hadoop/tmp/dfs/namesecondary/current/"
-rw-rw-r-- 1 bigdata2026 bigdata2026      214 Sep 30 17:06 VERSION
-rw-rw-r-- 1 bigdata2026 bigdata2026      954 Sep 30 17:06 fsimage_0000000000000000062
-rw-rw-r-- 1 bigdata2026 bigdata2026       62 Sep 30 17:06 fsimage_0000000000000000062.md5
```

**Analisis:** `fsimage_0000000000000000062` berarti transaction ID 62. Ini bukti 2NN berhasil menarik checkpoint dari NameNode. File `.md5` adalah checksum untuk memastikan integritas file saat dipindahkan.

Web UI 2NN bisa diakses di `http://192.168.110.219:9868`.

> Catatan penting: karena `dfs.namenode.checkpoint.dir` tidak di-set eksplisit, Hadoop memakai default `hadoop.tmp.dir/dfs/namesecondary`, yaitu `/opt/hadoop/tmp/dfs/namesecondary`. Folder `/opt/hadoop/dfs/namesecondary` **tidak ada**. Ini sempat menyebabkan error saat mencoba copy checkpoint.

---

## TUGAS 6 — Mengganti NameNode dari Secondary NameNode (Manual Failover)

### Konsep
Prosedur **darurat** untuk memindahkan peran NameNode ke PC lain tanpa kehilangan metadata.
Berbeda dari Hadoop HA (High Availability) + ZooKeeper yang bisa failover otomatis dalam hitungan detik, di sini failover dilakukan manual memakai checkpoint dari 2NN.

### File yang terlibat
* `fsimage` — snapshot metadata HDFS (ada di NameNode **dan** Secondary NameNode)
* `edits` — log perubahan terbaru (hanya ada di NameNode)
* Path NameNode: `/opt/hadoop/dfs/name/current/`
* Path 2NN: `/opt/hadoop/tmp/dfs/namesecondary/current/`

### Langkah 1 — Arahkan core-site.xml ke NameNode baru

```bash
nano /opt/hadoop/etc/hadoop/core-site.xml
```

Nilai `fs.defaultFS` diubah dari Master lama ke kandidat NameNode baru:

![core-site.xml diarahkan ke .219](tugas-6-core-site-219.png)

```xml
<property>
  <name>fs.defaultFS</name>
  <value>hdfs://192.168.110.219:9000</value>
</property>
<property>
  <name>hadoop.tmp.dir</name>
  <value>/opt/hadoop/tmp</value>
</property>
```

### Langkah 2 — Distribusikan config baru ke semua worker

```bash
for i in $(seq 202 218); do
  scp /opt/hadoop/etc/hadoop/core-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/
done
```

Hasil di terminal: 17 baris `core-site.xml 100% 231` — artinya file 231 byte berhasil terkirim ke seluruh worker `.202` sampai `.218`.

### Langkah 3 — Jalankan NameNode baru

```bash
hdfs namenode   # tanpa -format, demi keamanan data tidak dihapus
```

### Hasil yang Muncul

```
namenode is running as process 32310.  Stop it first and ensure
/tmp/hadoop-bigdata2026-namenode.pid file is empty before retry.
```

### Analisis Output

Pesan ini **bukan kegagalan fatal**, melainkan proteksi Hadoop. NameNode dengan PID `32310` masih aktif di Master, jadi Hadoop menolak melantik NameNode kedua di lokasi yang sama.

Secara fundamental, yang terjadi adalah **konflik satu slot Master** — tidak boleh ada dua NameNode menulis metadata yang sama. Kalau dipaksa, NameNode baru akan membuat `VERSION` sendiri dan blok yang ada bisa dianggap hilang, meski byte data di DataNode masih utuh.

Karena NameNode utama masih sehat, prosedur yang benar adalah menyalin checkpoint ke lokasi kandidat, bukan menyalakan daemon kedua di atas daemon yang aktif.

### Verifikasi checkpoint di Secondary NameNode

Sebelum premisa NameNode utama mati benar-benar terpenuhi, checkpoint di 2NN dicek dulu:

```bash
ssh bigdata2026@192.168.110.219 "jps | grep -i secondary"
32247 SecondaryNameNode

ssh bigdata2026@192.168.110.219 "ls -la /opt/hadoop/tmp/dfs/namesecondary/current/"
```

Hasil:

| File | Ukuran | Keterangan |
|---|---|---|
| `VERSION` | 214 B | Metadata versi format HDFS |
| `fsimage_0000000000000000062` | 954 B | Snapshot metadata, transaction ID 62 |
| `fsimage_0000000000000000062.md5` | 62 B | Checksum untuk verifikasi integritas |
| `edits_0000000000000000060-0000000000000000060` | 1.0 MB | Log transaksi pasca-checkpoint |
| `edits_0000000000000000061-0000000000000000062` | 42 B | Log transaksi terbaru |

Keberadaan `fsimage_0000000000000000062` berarti checkpoint siap dipromosikan seandainya Master benar-benar gagal.

### Langkah 4 — Salin checkpoint ke NameNode baru (perintah koreksi)

```bash
# Gunakan path ASLI hasil verifikasi, bukan path asumsi awal
scp -r bigdata2026@192.168.110.219:/opt/hadoop/tmp/dfs/namesecondary/current/fsimage_0000000000000000062 ~/
```

Percobaan awal dengan path `/opt/hadoop/dfs/namesecondary/current/` gagal:

```
scp: remote readdir("/opt/hadoop/dfs/namesecondary/current/"): No such file or directory
```

Penyebabnya: `dfs.namenode.checkpoint.dir` tidak di-set di `hdfs-site.xml`, sehingga Hadoop memakai default `hadoop.tmp.dir/dfs/namesecondary`. Folder `/opt/hadoop/dfs/` memang tidak ada sama sekali di `.219` — PC ini hanya menjalankan peran Secondary NameNode, jadi tidak punya `dfs/data` maupun `dfs/name`.

Copy keduawfell berhasil untuk bobot file, tetapi `/tmp` di Master sudah penuh:

```
scp: write local "/tmp/fsimage_0000000000000000062": Disk quota exceeded
```

Solusinya menyalin ke direktori home, yang punya kuota lebih besar:

```bash
scp bigdata2026@192.168.110.219:/opt/hadoop/tmp/dfs/namesecondary/current/fsimage_0000000000000000062 ~/
ls -lh ~/fsimage_0000000000000000062
```

### Catatan untuk Dosen
Untuk cluster produksi modern, failover Hadoop HA dengan ZooKeeper jauh lebih baik. Prosedur manual di atas dipakai murni untuk memahami konsep checkpoint dan recovery.

---

## TUGAS 7 — Bukti Data Sudah Terduplikasi

### Konsep
Replikasi adalahSALinan data. Karena `dfs.replication=3`, setiap blok ada di 3 DataNode berbeda.

### Metode 1 — `hdfs fsck` (paling lengkap)

```bash
hdfs fsck /praktikum/data/bigfile_10gb.bin -files -blocks -locations
```

![Ringkasan fsck: HEALTHY, 17 data-nodes, replikasi 3.0](tugas-7-fsck-summary.png)

**Analisis Output (bagian paling penting):**

```
Status: HEALTHY
Number of data-nodes: 17
Total blocks (validated): 80 (avg. block size 134217728 B)
Minimally replicated blocks: 80 (100.0 %)
Under-replicated blocks: 0 (0.0 %)
Default replication factor: 3
Average block replication: 3.0
Missing blocks: 0
Corrupt blocks: 0
```

| Baris | Nilai | Interpretasi |
|---|---|---|
| `Status: HEALTHY` | Tidak ada metadata yang hilang | Cluster sehat |
| `Number of data-nodes: 17` | Semua worker hidup | `.202` s/d `.218` |
| `Total blocks: 80` | `10 GiB ÷ 128 MiB = 80` | Konsisten dengan Tugas 1 |
| `avg. block size 134217728 B` | 128 MB | Cocok dengan `dfs.blocksize` |
| `Minimally replicated: 80 (100%)` | Semua blok punya ≥3 salinan | Tidak ada data berisiko hilang |
| `Under-replicated: 0` | Tidak ada blok kurang dari 3 salinan | Semua blok lengkap |
| `Average block replication: 3.0` | Rata-rata tiap blok ada di 3 PC | Target tercapai |
| `Missing blocks: 0` | Tidak ada blok hilang | Integritas data terjaga |
| `Corrupt blocks: 0` | Tidak ada blok rusak | Data valid seluruhnya |

![Daftar 80 blok dengan detail lokasi replikasi](tugas-7-fsck-blok-lokasi.png)

**Analisis Output (per blok):**

Setiap baris blok punya format:

```
1. BP-1195512298-...:blk_1073741834_1010 len=134217728 live_repl=3
   [DatanodeInfoWithStorage[192.168.110.217:9866,...],
    DatanodeInfoWithStorage[192.168.110.209:9866,...],
    DatanodeInfoWithStorage[192.168.110.203:9866,...]]
```

* `len=134217728` — panjang blok tepat 128 MB
* `live_repl=3` — blok ini hidup di **3** DataNode
* `BP-1195512298` — sama untuk semua blok, artinya semua blok ini milik satu NameNode
* Nomor blok berurutan dari `blk_1073741834` naik bertahap
* Setiap blok punya 3 IP berbeda, dan polanya bergantian agar beban tersebar merata

**Hitungan silang:** `80 blok × 3 replika = 240` salinan fisik. Rata-rata per DataNode: `240 ÷ 17 ≈ 14` blok per PC.

### Metode 2 — Via Web UI

Buka `http://192.168.110.201:9870` → **Utilities** → **Browse the file system** → klik file → klik block ID.

![Availability tiga PC untuk blok smoke-test.txt](tugas-2-lokasi-blok-ui.png)

Kolom **Availability** menunjukkan `pc207`, `pc215`, `pc213` — tiga PC berbeda menyimpan blok yang sama.

### Metode 3 — Cek fisik di DataNode

```bash
# Ambil Block ID dari fsck, contoh: blk_1073741834
BLOCK_ID="blk_1073741834"

for i in 202 203 204 205 206; do
  RESULT=$(ssh -n bigdata2026@192.168.110.$i "find /opt/hadoop/dfs/data -name '${BLOCK_ID}' 2>/dev/null")
  if [ -n "$RESULT" ]; then
    echo "DITEMUKAN di 192.168.110.$i: $RESULT"
  fi
done
```

Kalau `blk_1073741834` ditemukan di 3 PC berbeda, replikasi terbukti bekerja.

---

## TUGAS 8 — Cabut LAN DataNode, Cek Data Masih Bisa Diakses

### Konsep yang didemonstrasikan
Ini adalah **Fault Tolerance**, keunggulan utama HDFS. Karena tiap blok ada di 3 DataNode, satu DataNode mati tidak menghentikan layanan.

### Prosedur yang dilakukan

**Langkah 1 — Siapkan file uji besar**

```bash
dd if=/dev/zero bs=1M count=10240 | time hdfs dfs -put - /praktikum/data/bigfile.bin
```

**Langkah 2 — Cabut kabel LAN** dari PC worker yang dipilih.

**Langkah 3 — Amati proses upload di terminal Master**

![NoRouteToHost saat upload setelah node dicabut](tugas-8-put-gagal-208.png)

```
java.io.IOException: Got error, status=ERROR, status message , ack with firstBadLink as 192.168.110.208:9866
WARN hdfs.DataStreamer: Exception in createBlockOutputStream blk_1073741914_1090
WARN hdfs.DataStreamer: Error Recovery for BP-...:blk_1073741914_1090 in pipeline
  [DatanodeInfoWithStorage[192.168.110.215:9866,...],
   DatanodeInfoWithStorage[192.168.110.208:9866,...],
   DatanodeInfoWithStorage[192.168.110.218:9866,...]]: datanode 0(...) is bad.
WARN hdfs.DataStreamer: Excluding datanode DatanodeInfoWithStorage[192.168.110.208:9866,...]
```

**Analisis Output:**

`192.168.110.208` adalah PC yang kabelsnya dicabut. Gejalanya `NoRouteToHostException` — sistem operasi tidak punya jalur routing ke IP tersebut, berbeda dari `Connection Refused` yang berarti host hidup tapi port tertutup.

HDFS tidak langsung gagal. NameNode melihat `firstBadLink`, lalu menjalankan **pipeline recovery**: mengganti DataNode bermasalah dengan replika lain dalam pipeline. Perintah `Excluding datanode` menandai `.208` sebagaijewarna penolakan sementara.

![Log error recovery berlanjut](tugas-8-recovery-log.png)

```
WARN hdfs.DataStreamer: Abandoning BP-1195512298-...:blk_1073741916_1094
WARN hdfs.DataStreamer: Excluding datanode DatanodeInfoWithStorage[192.168.110.208:9866,...]
java.net.NoRouteToHostException: No route to host
```

Yang terlihat: Hadoop membentuk pipeline baru dengan 3 DataNode lain, lalu mengulang upload blok. Ini yang membuatnya **tidak berhenti** meski ada node mati di tengah operasi.

**Langkah 4 — Perhatikan status di Web UI saat upload terhenti**

![Upload terhenti, file belum final](tugas-8-copying-ui.png)

Muncul file `bigfile.bin__COPYING_` sebesar **1.5 GB**. Akhiran `__COPYING_` menandakan upload belum selesai — file final baru muncul setelah `-put` selesai 100%.

![Blok hanya punya 2 replika karena satu PC mati](tugas-8-under-replicated.png)

| Field | Nilai |
|---|---|
| Block ID | `1073741915` |
| Generation Stamp | `1093` |
| Size | `134217728` (128 MB) |
| Availability | `pc202`, `pc214` — **hanya 2** |

Dari daftar zone di `tugas-7-fsck-summary.png`, blok ini mestinya ada di 3 PC. Sekarang hanya 2, karena PC ketiga sedang offline.

**Langkah 5 — Bukti utama: data tetap bisa dibaca**

![Baca file meski satu DataNode mati](tugas-8-cat-still-readable.png)

```
WARN hdfs.DFSClient: Failed to connect to /192.168.110.213:9866 for file /smoke-test.txt
  for block BP-...:blk_1073741825_1001.
  Error is No route to host. Add to deadNodes and continue with other datanodes.
INFO hdfs.DFSClient: Successfully connected to /192.168.110.215:9866
  for BP-...:blk_1073741825_1001
```

**Analisis Output — inilah inti pembuktian:**

Tiga baris ini adalah mechanisme fault tolerance bekerja:

1. `Failed to connect to /192.168.110.213:9866` — HDFS mencoba NodeManager pertama untuk blok `blk_1073741825_1001`, gagal karena `.213` mati
2. `Add to deadNodes and continue with other datanodes` — HDFS **tidak berhenti**, tapi mendaftarkan `.213` ke daftar node mati lalu mencoba node lain
3. `Successfully connected to /192.168.110.215:9866` — Berhasil membaca blok yang sama dari `.215`, PC yang sehat

`blk_1073741825_1001` adalah blok milik `smoke-test.txt` yang tercatat di Tugas 2 disimpan di `pc207`, `pc215`, `pc213`. Ketika `pc213` mati, HDFS otomatis membaca dari `pc215` — replika kedua. Inilah alasan `dfs.replication=3` wajib: dengan replikasi 1, satu node mati berarti data hilang.

### Kesimpulan
Sinyal-sinyal NameNode(`dfs dfsadmin -report`) menunjukkan `Dead datanodes` bertambah, dan UI di `http://192.168.110.201:9870` menandai node merah. HDFS otomatis menjalankan re-replikasi ke node sehat agar jumlah replika kembali 3.

---

## TUGAS 9 — Upload File Besar (10-100 GB) ke HDFS

### Konsep
Keunggulan HDFS terletak pada file besar: semakin besar file, semakin jelas bagaimana HDFS memecahnya menjadi banyak blok tersebar ke banyak DataNode.

### Cara membuat file besar

**Metode 1 — Generate dengan `dd` (paling cepat, tapi isinya binary)**

```bash
# Data acak, 10 GB
dd if=/dev/urandom of=/tmp/bigfile_10gb.bin bs=1M count=10240

# Isi nol, lebih cepat
dd if=/dev/zero of=/tmp/bigfile_10gb.bin bs=1M count=10240
```

`bs=1M count=10240` berarti 10240 blok × 1 MB = 10240 MB = 10 GB.

**Metode 2 — Gabungkan file teks yang ada**

```bash
TARGET_FILE="/tmp/bigfile_10gb.txt"
SOURCE="/opt/hadoop/NOTICE.txt"
while [ $(du -b "$TARGET_FILE" 2>/dev/null | cut -f1) -lt 10737418240 ]; do
  cat "$SOURCE" >> "$TARGET_FILE"
done
```

### Upload ke HDFS

**Percobaan pertama — gagal karena kuota disk lokal**

```bash
dd if=/dev/urandom of=/tmp/bigfile_10gb.bin bs=1M count=10240
```

```
dd: IO error: Disk quota exceeded
```

File 10 GB tidak muat di `/tmp`. Karena itu file langsung di-stream dari `dd` ke HDFS tanpa disimpan lokal dulu.

**Percobaan kedua — berhasil via pipe**

```bash
dd if=/dev/zero bs=1M count=10240 | time hdfs dfs -put - /praktikum/data/bigfile_10gb.bin
```

![Upload 10 GB via pipe](tugas-9-dd-put-10gb.png)

```
10240+0 records in
10240+0 records out
10737418240 bytes (11 GB, 10 GiB) copied, 561.646 s, 19 MB/s
```

**Analisis Output:**

| Angka | Makna |
|---|---|
| `10737418240 bytes` | Total byte: `10240 × 1048576` = 10 GiB tepat |
| `11 GB, 10 GiB` | 10 GiB ditampilkan dua kali: satuan desimal (11 GB) dan biner (10 GiB) |
| `561.646 s` | Lama transfer, sekitar 9 menit 21 detik |
| `19 MB/s` | Kecepatan rata-rata upload |

Perhitungan kecepatan: `10 GiB ÷ 562 detik ≈ 19 MB/s`. Ini wajar untuk jaringan lab berlabel LAN pada 1 Gbps, karena ada 17 replika yang ditulis bersamaan.

Pipeline `dd | hdfs dfs -put -` punya keuntungan: disk lokal tidak perlu menyimpan file 10 GB, data mengalir langsung ke HDFS.

### Verifikasi file masuk HDFS

![Listing file 10 GB di /praktikum/data](tugas-9-listing-10gb.png)

| Nama | Ukuran | Replication | Block Size | Dimodifikasi |
|---|---|---|---|---|
| `bigfile_10gb.bin` | **10 GB** | **3** | **128 MB** | Sep 30 17:19 |
| `contoh.txt` | 47 B | 3 | 128 MB | Sep 30 16:31 |

Kolom Replication `3` dan Block Size `128 MB` memastikan konfigurasi `dfs.blocksize` benar-benar diterapkan.

### Melihat HDFS memecah file besar

![Blok pertama file 10 GB beserta lokasi replikasi](tugas-9-blok0-10gb.png)

Blok pertama `blk_1073741833`:

| Field | Nilai |
|---|---|
| Block ID | `1073741833` |
| Generation Stamp | `1009` |
| Size | `134217728` (128 MB) |
| Availability | `pc215`, `pc203`, `pc217` |

Untuk melihat seluruh 80 blok:

```bash
hdfs fsck /praktikum/data/bigfile_10gb.bin -files -blocks -locations 2>/dev/null | head -50
```

Outputnya 80 baris, masing-masing `len=134217728 live_repl=3` dengan tiga DataNode berbeda. Detail lengkap ada di TUGAS 7.

---

## TUGAS 10 — Install MongoDB di Cluster

### Konsep
MongoDB adalah database NoSQL berbasis dokumen (JSON/BSON). Berbeda dengan Hadoop yang untuk batch processing data sangat besar, MongoDB cocok untuk data yang perlu diakses real-time. Di ekosistem Big Data keduanya sering dipakai bersama.

### Command instalasi di Master `.201`

```bash
# 1. Install dependencies
sudo apt install -y gnupg curl

# 2. Import GPG key resmi MongoDB
curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | \
  sudo gpg -o /usr/share/keyrings/mongodb-server-8.0.gpg --dearmor

# 3. Tambahkan repository
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] \
  https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" | \
  sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list

# 4. Install MongoDB
sudo apt update
sudo apt install -y mongodb-org

# 5. Jalankan service
sudo systemctl start mongod
sudo systemctl enable mongod    # auto-start saat boot
sudo systemctl status mongod    # cek status

# 6. Verifikasi versi
mongod --version
```

### Screenshot 1 — Install berhasil

![Install mongodb-org 8.0.32 selesai](tugas-10-install-mongodb.png)

**Analisis Output:**

* `Fetched 202 MB` — total 9 paket `mongodb-org-database-tools`, `mongosh 2.13.0`, `mongos`, `mongod 8.0.32` terunduh dari `repo.mongodb.org`.
* `Selecting previously unselected package` berlanjut ke `Setting up mongodb-org (8.0.32)` — artinya instalasi selesai tanpa error dependensi.
* Ini bukti langkah `sudo apt install -y mongodb-org` benar-benar jalan di Master `.201`.

### Screenshot 2 — Service sempat gagal lalu running

![mongod Active running setelah fix](tugas-10-service-running.png)

**Analisis Output:**

* Awalnya `Active: failed (Result: exit-code)` dengan log `MongoDB cannot start: Linux kernel versions 6.19` — kernel lab terlalu baru untuk default MongoDB 8.0.
* Perbaikannya via systemd override `Environment="GLIBC_TUNABLES=glibc.pthread.rseq=1"` (lihat `tugas-10-override-fix.png`), lalu `daemon-reload` + `start mongod`.
* Hasil akhir `Active: active (running) since Wed 2026-10-07 17:08:44 WIB`, `Main PID 29343`, memori ~70 MB. Ini bukti service hidup dan `enable` agar auto-start saat boot.

### Verifikasi dengan `mongosh`

```bash
mongosh
# prompt akan tampil: test>

show dbs                              # lihat semua database
use praktikum                         # buat/pilih database
db.mahasiswa.insertOne({ nama: "Rafi", prodi: "Ilmu Komputer", semester: 3 })
db.mahasiswa.find()                   # lihat data
exit
```

![mongosh terhubung ke MongoDB 8.0.32](tugas-10-mongosh-connect.png)

**Analisis Output:** `Connecting to mongodb://127.0.0.1:27017`, `Using MongoDB: 8.0.32`, `Using Mongosh: 2.13.0`. Warning soal XFS dan access control itu normal untuk lab — yang penting koneksi lokal berhasil.

![Insert dan find berhasil](tugas-10-insert-find.png)

**Analisis Output:** `insertOne({ nama: "Rafi", prodi: "Ilmu Komputer", semester: 3 })` mengembalikan `acknowledged: true` dengan `insertedId: ObjectId(...)`, lalu `find()` menampilkan dokumen yang sama. Ini bukti CRUD dasar jalan di database `praktikum`, sesuai isi screenshot.

### Mengakses MongoDB dari Worker Node

**1. Ubah binding di `/etc/mongod.conf`**

```yaml
net:
  port: 27017
  bindIp: 0.0.0.0   # ubah dari 127.0.0.1
```

![bindIp 0.0.0.0 agar bisa diakses worker](tugas-10-bindip-config.png)

**2. Fix systemd override agar service stabil**

![Override GLIBC_TUNABLES untuk kernel 6.19](tugas-10-override-fix.png)

Isinya hanya satu baris aktif:

```ini
[Service]
Environment="GLIBC_TUNABLES=glibc.pthread.rseq=1"
```

**3. Restart dan test dari worker**

```bash
sudo systemctl restart mongod
```

```bash
# Di PC Worker mana saja
mongosh --host 192.168.110.201 --port 27017
```

`bindIp: 0.0.0.0` diperlukan karena default MongoDB hanya mendengarkan di localhost, sehingga worker tidak bisa terhubung dan MongoDB otomatis menolak koneksi dari luar.

---

## Ringkasan Command yang Dipakai

| Tugas | Command Utama |
|---|---|
| 1 | `nano /opt/hadoop/etc/hadoop/hdfs-site.xml` (set `dfs.blocksize`) |
| 2 | Web UI `:9870` → Utilities → Browse File System |
| 3 | `hdfs dfs -put / -get / -ls / -cat / -rm / -du -h` |
| 4 | `hdfs dfs -setrep -w 2 -R /praktikum/` |
| 5 | `hdfs --daemon start secondarynamenode`, `jps \| grep -i secondary` |
| 6 | `nano core-site.xml`, `hdfs namenode`, `scp .../namesecondary/current/fsimage_*` |
| 7 | `hdfs fsck /praktikum/data/bigfile_10gb.bin -files -blocks -locations` |
| 8 | `dd \| hdfs dfs -put -`, `hdfs dfs -cat /smoke-test.txt` |
| 9 | `dd if=/dev/zero bs=1M count=10240 \| time hdfs dfs -put -` |
| 10 | `sudo apt install mongodb-org`, `mongosh --host 192.168.110.201` |

## Daftar Screenshot

| File | Tugas | Isi |
|---|---|---|
| `tugas-1-ukuran-blok.png` | 1, 5 | `hdfs-site.xml` dengan `dfs.blocksize=134217728` + `secondary.http-address` |
| `tugas-2-lokasi-blok-ui.png` | 2, 7 | Blok `smoke-test.txt`, avail 3 PC |
| `tugas-6-core-site-219.png` | 6 | `core-site.xml` diarahkan ke `.219` |
| `tugas-7-fsck-summary.png` | 7 | HEALTHY, 17 node, 80 blok, repl 3.0 |
| `tugas-7-fsck-blok-lokasi.png` | 7 | 80 blok dengan `live_repl=3` |
| `tugas-8-put-gagal-208.png` | 8 | Upload gagal karena `.208` mati |
| `tugas-8-recovery-log.png` | 8 | Pipeline recovery, exclude node |
| `tugas-8-copying-ui.png` | 8 | File `__COPYING_` 1.5 GB |
| `tugas-8-under-replicated.png` | 8 | Blok hanya 2 replika |
| `tugas-8-cat-still-readable.png` | 8 | Baca data sukses dari `.215` |
| `tugas-9-dd-put-10gb.png` | 9 | `dd \| hdfs dfs -put`, 10 GiB copied |
| `tugas-9-listing-10gb.png` | 3, 9 | Listing `/praktikum/data` |
| `tugas-9-blok0-10gb.png` | 9 | Blok 0 file 10 GB, avail 3 PC |
| `tugas-10-install-mongodb.png` | 10 | Install mongodb-org 8.0.32 selesai, Fetched 202 MB |
| `tugas-10-service-running.png` | 10 | mongod Active running setelah fix kernel 6.19 |
| `tugas-10-mongosh-connect.png` | 10 | mongosh terhubung ke 127.0.0.1:27017 |
| `tugas-10-insert-find.png` | 10 | insertOne acknowledged + find tampil |
| `tugas-10-override-fix.png` | 10 | Override GLIBC_TUNABLES di systemd |
| `tugas-10-bindip-config.png` | 10 | mongod.conf bindIp 0.0.0.0 port 27017 |
| `duplikat-ukuran-blok-1..4.png` | 1 | Screenshot identik saat konfigurasi |

---

*Dokumentasi ini disusun untuk laporan dan presentasi mata kuliah Big Data Analysis.*
