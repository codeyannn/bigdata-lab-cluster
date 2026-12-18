# ⚡ Panduan Praktikum & Pembuktian Apache Spark (Cluster Lab 18 PC)

> **Mata Kuliah:** Big Data Analysis  
> **Lingkungan:** Cluster Lab 18+1 PC (`192.168.110.201` Master, `.202–.219` Worker, user `bigdata2026`)  
> **Versi:** Apache Spark `4.3.0` (on YARN) | Apache Hadoop `3.5.0` | Java `17`

Dokumen ini berisi **tahapan simpel siap ketik** di PC Master (`192.168.110.201`) untuk membuktikan 3 hal secara nyata kepada dosen:
1. **Apache Spark `4.3.0` sudah terpasang** di master dan seluruh PC worker.
2. **Spark berhasil dijalankan di atas YARN (`--master yarn`)** dan komputasinya benar-benar **terdistribusi ke banyak worker**.
3. **Keunggulan Spark terbukti**: lebih cepat dibanding Hadoop MapReduce pada data **10 GB di HDFS** dan mendukung ***in-memory caching*** (iterasi ke-2 jauh lebih cepat dari iterasi ke-1).

---

## 📋 Tahap 1 — Bukti Instalasi Spark & Kesiapan Cluster

Jalankan semua perintah berikut dari terminal PC Master **`192.168.110.201`**:

### 1.1 — Pastikan Environment & Daemon HDFS/YARN Aktif
```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/opt/hadoop
export SPARK_HOME=/opt/spark
export PATH="$SPARK_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"

# Nyalakan HDFS & YARN jika belum jalan
start-dfs.sh
start-yarn.sh

# Cek daemon di master (NameNode, ResourceManager, dll.)
jps

# Cek jumlah worker YARN yang statusnya RUNNING (harus > 1 node)
yarn node -list -states RUNNING
```
> 📸 **Screenshot 1:** Tampilkan output `yarn node -list -states RUNNING` dan `jps` di master.

---

### 1.2 — Cek Instalasi Apache Spark di Master & Seluruh Worker (`.202–.219`)
```bash
# Cek versi Spark di Master
/opt/spark/bin/spark-submit --version 2>&1 | head -n 10

# Cek cepat apakah /opt/spark/bin/spark-submit terpasang di semua worker
for i in $(seq 202 219); do
    echo -n "192.168.110.$i : "
    ssh -o ConnectTimeout=3 bigdata2026@192.168.110.$i \
        '/opt/spark/bin/spark-submit --version 2>&1 | grep -m1 "version"' || echo "GAGAL/OFFLINE"
done
```
> 📸 **Screenshot 2:** Tampilkan versi Spark `4.3.0` di master dan daftar IP `.202–.219` yang mencetak `version 4.3.0`.

---

### 1.3 — Cek File Dataset 10 GB di HDFS
```bash
# Lihat file besar yang tersedia di HDFS lab
hdfs dfs -ls -h /praktikum/data /user/bigdata2026 2>/dev/null
```
Pilih **salah satu** path 10 GB yang muncul lalu simpan ke variabel `INPUT_10GB` (sesuaikan jika nama file berbeda):
```bash
# Contoh jika yang ada /praktikum/data/error-bom-10g.txt:
export INPUT_10GB="/praktikum/data/error-bom-10g.txt"

# (Atau jika yang ada /user/bigdata2026/bigdata_10GB.txt, pakai baris ini):
# export INPUT_10GB="/user/bigdata2026/bigdata_10GB.txt"

echo "Dataset uji aktif: $INPUT_10GB"
hdfs dfs -du -s -h "$INPUT_10GB"
```

---

## 🚀 Tahap 2 — Bukti Spark Berjalan & Terdistribusi di YARN

Kita buat skrip kecil `/tmp/uji_distribusi_spark.py` yang membaca file 10 GB dari HDFS, mencetak **daftar hostname PC worker** yang ikut mengeksekusi partisi, menghitung jumlah token `Error` dan `Bom` (WordCount), lalu menyimpan hasilnya ke HDFS.

### 2.1 — Buat Skrip Uji Distribusi & WordCount 10 GB
```bash
cat <<'PYEOF' > /tmp/uji_distribusi_spark.py
import sys  # Read HDFS input and output paths from command-line arguments
import time  # Measure wall-clock execution latency for benchmark reporting
import socket  # Inspect actual worker hostnames executing Spark partitions
from pyspark.sql import SparkSession  # Entry point for Spark cluster execution

input_path = sys.argv[1]
output_path = sys.argv[2]

spark = SparkSession.builder.appName("Uji_Distribusi_Spark_10GB").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

t0 = time.time()
rdd = sc.textFile(input_path)

# Prove distributed execution by collecting unique hostnames across partitions
worker_hosts = sorted(rdd.mapPartitions(lambda _: [socket.gethostname()]).distinct().collect())

# Count target tokens (or total words) across the 10 GB dataset
counts = (
    rdd.flatMap(lambda line: line.split())
       .filter(lambda w: w in ("Error", "Bom"))
       .map(lambda w: (w, 1))
       .reduceByKey(lambda a, b: a + b)
)
counts.saveAsTextFile(output_path)
durasi = time.time() - t0

print("====================================================")
print(f"Jumlah Worker Terlibat : {len(worker_hosts)} PC")
print(f"Daftar Hostname Worker : {worker_hosts}")
print(f"Durasi Spark WordCount : {durasi:.2f} detik")
print("====================================================")

spark.stop()
PYEOF
```

### 2.2 — Jalankan di YARN (`--master yarn`) dengan Pengukuran Waktu
```bash
# Hapus folder output lama di HDFS jika sudah ada
hdfs dfs -rm -r -f /user/bigdata2026/spark-lab/out_wc_10gb

# Jalankan Spark on YARN (8 executor x 2 core, 2 GB RAM per executor)
time /opt/spark/bin/spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 8 \
    --executor-cores 2 \
    --executor-memory 2g \
    --driver-memory 1g \
    --conf spark.pyspark.python=/usr/bin/python3 \
    --conf spark.pyspark.driver.python=/usr/bin/python3 \
    /tmp/uji_distribusi_spark.py \
    "$INPUT_10GB" \
    /user/bigdata2026/spark-lab/out_wc_10gb
```
> 📸 **Screenshot 3:** Capture output terminal yang memperlihatkan `Jumlah Worker Terlibat`, `Daftar Hostname Worker`, `Durasi Spark WordCount`, dan waktu `real` dari perintah `time`.

### 2.3 — Verifikasi Hasil Output HDFS & Status YARN
```bash
# Cek hasil WordCount yang ditulis Spark ke HDFS
hdfs dfs -ls /user/bigdata2026/spark-lab/out_wc_10gb
hdfs dfs -cat /user/bigdata2026/spark-lab/out_wc_10gb/part-*

# Cek status aplikasi terakhir di YARN (harus Final-State : SUCCEEDED)
yarn application -list -appStates FINISHED | head -n 10
```
Ambil `application_xxx_xxxx` paling baru dari daftar di atas, lalu cek detailnya:
```bash
yarn application -status <GANTI_DENGAN_APPLICATION_ID>
```
> 📸 **Screenshot 4:** Output `hdfs dfs -cat .../part-*` dan `yarn application -status ...` yang menampilkan `Final-State : SUCCEEDED`.  
> 📸 **Screenshot 5:** Buka browser ke **`http://192.168.110.201:8088`** (YARN ResourceManager UI), lalu capture halaman aplikasi Spark yang berstatus `FINISHED / SUCCEEDED` (atau halaman `Nodes` yang memperlihatkan 17 worker aktif).

---

## ⚡ Tahap 3 — Bukti Keunggulan Spark (vs MapReduce & *In-Memory Cache*)

### 3A — Benchmark Kecepatan: Spark vs Hadoop MapReduce (Dataset 10 GB yang Sama)
Jalankan Hadoop MapReduce WordCount pada file `$INPUT_10GB` yang sama untuk membandingkan durasi `real` (detik):
```bash
hdfs dfs -rm -r -f /user/bigdata2026/mr-lab/out_wc_10gb

time hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar \
    wordcount \
    "$INPUT_10GB" \
    /user/bigdata2026/mr-lab/out_wc_10gb
```
> 💡 **Tips Waktu Lab:** Eksekusi MapReduce pada 10 GB bisa memakan waktu beberapa menit. Jika waktu praktikum mepet, cukup jalankan `time` pada **1 file sampel ~1 GB** untuk keduanya (Spark vs MapReduce) agar perbandingannya tetap *apple-to-apple* dan cepat selesai.
>
> 📸 **Screenshot 6:** Hasil akhir MapReduce beserta waktu `real` dari `time` (untuk dibandingkan dengan waktu `real` Spark di Screenshot 3).

---

### 3B — Bukti *In-Memory Caching* (Pass 1 Disk HDFS vs Pass 2 & 3 RAM Executor)
Skrip ini memfilter baris yang relevan dari 10 GB lalu memanggil `.persist(StorageLevel.MEMORY_AND_DISK_SER)` agar aman dari *Out-Of-Memory* di executor:

```bash
cat <<'PYEOF' > /tmp/uji_cache_spark.py
import sys  # Read target HDFS dataset path
import time  # Measure cold-read vs warm-cache latency
from pyspark import StorageLevel  # Use serialized in-memory storage to prevent OOM
from pyspark.sql import SparkSession  # Entry point for Spark SQL & DataFrame API

input_path = sys.argv[1]
spark = SparkSession.builder.appName("Uji_InMemory_Cache_Spark").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read 10 GB text file and keep rows containing Error/Bom for iterative queries
df = spark.read.text(input_path).filter("value LIKE '%Error%' OR value LIKE '%Bom%'")
df.persist(StorageLevel.MEMORY_AND_DISK_SER)

# Pass 1: Cold read from HDFS + populate executor RAM cache
t1 = time.time()
c1 = df.count()
d1 = time.time() - t1

# Pass 2: Warm read directly from executor RAM
t2 = time.time()
c2 = df.count()
d2 = time.time() - t2

# Pass 3: Second iterative query from RAM
t3 = time.time()
c3 = df.filter("value LIKE '%Error%'").count()
d3 = time.time() - t3

print("====================================================")
print(f"Total Baris Terfilter       : {c1:,}")
print(f"Pass 1 (Baca HDFS + Cache)  : {d1:.2f} detik")
print(f"Pass 2 (Baca dari RAM)      : {d2:.2f} detik")
print(f"Pass 3 (Filter di RAM)      : {d3:.2f} detik")
print(f"Speedup Pass 1 -> Pass 2    : {d1 / max(d2, 0.01):.1f}x lebih cepat")
print("====================================================")

df.unpersist()
spark.stop()
PYEOF
```

Jalankan di YARN:
```bash
/opt/spark/bin/spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 8 \
    --executor-cores 2 \
    --executor-memory 2g \
    --driver-memory 1g \
    --conf spark.pyspark.python=/usr/bin/python3 \
    --conf spark.pyspark.driver.python=/usr/bin/python3 \
    /tmp/uji_cache_spark.py \
    "$INPUT_10GB"
```
> 📸 **Screenshot 7:** Output terminal yang menampilkan selisih waktu `Pass 1 (Baca HDFS + Cache)` vs `Pass 2` & `Pass 3` serta rasio `Speedup`.  
> 📸 **Screenshot 8 (Opsional/Bonus):** Jalankan ulang skrip `spark-praktikum` bawaan kelompok jika belum di-screenshot (`rating_analysis.py`, `spark_sql.py`, `wordcount.py`) beserta hasil `hdfs dfs -cat`.

---

## ✅ Tahap 4 — Checklist 8 Bukti Screenshot & Log Wajib

| No | Nama Bukti | Perintah / Sumber | Hal Wajib Terlihat | Masuk ke Bagian Laporan |
|---|---|---|---|---|
| **1** | Kesiapan Cluster HDFS & YARN | `jps` & `yarn node -list -states RUNNING` | `NameNode`, `ResourceManager`, dan worker status `RUNNING` | Bagian 2 (Instalasi & Cluster) |
| **2** | Bukti Spark 4.3.0 Terpasang | `spark-submit --version` + loop SSH `.202–.219` | `version 4.3.0` di master & semua worker | Bagian 2 (Instalasi & Konfigurasi) |
| **3** | Eksekusi Spark on YARN & Distribusi | `time spark-submit --master yarn ... /tmp/uji_distribusi_spark.py` | Daftar hostname > 1 PC worker + waktu `real` | Bagian 3 (Distribusi Worker) |
| **4** | Output HDFS & Status `SUCCEEDED` | `hdfs dfs -cat .../part-*` & `yarn application -status ...` | Isi output + `Final-State : SUCCEEDED` | Bagian 3 (Verifikasi Output) |
| **5** | Bukti Visual YARN Web UI | Browser `http://192.168.110.201:8088` | Aplikasi Spark `FINISHED / SUCCEEDED` | Bagian 3 (Bukti Cluster UI) |
| **6** | Benchmark MapReduce Pembanding | `time hadoop jar ... wordcount "$INPUT_10GB" ...` | Durasi `real` MapReduce pada data yang sama | Bagian 4.1 (Spark vs MapReduce) |
| **7** | Bukti *In-Memory Caching* | `spark-submit ... /tmp/uji_cache_spark.py` | Durasi `Pass 1` vs `Pass 2` & `Pass 3` + `Speedup` | Bagian 4.2 (Uji In-Memory Cache) |
| **8** | Skrip `spark-praktikum` Kelompok | `spark-submit ... spark_sql.py` / `rating_analysis.py` | Output `hdfs dfs -cat .../out_top_movies/part-*` | Bagian 3 / Lampiran |

---

## 🔧 Troubleshooting Singkat di Lab

- **`Name node is in safe mode`:** Jalankan `hdfs dfsadmin -safemode leave`.
- **`Output directory ... already exists`:** Hapus folder output HDFS dulu dengan `hdfs dfs -rm -r -f <path_output>`.
- **Aplikasi YARN stuck di `ACCEPTED` terlalu lama:** Cek apakah ada job lama yang nyangkut via `yarn application -list -appStates ACCEPTED,RUNNING`, lalu matikan dengan `yarn application -kill <APP_ID>`, atau turunkan `--num-executors` dari `8` ke `4`.
- **`UnsupportedClassVersionError`:** Pastikan `export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64` aktif di shell dan di `/opt/spark/conf/spark-env.sh`.
