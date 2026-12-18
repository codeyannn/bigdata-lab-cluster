# Panduan Praktikum HDFS Failover dan MapReduce Word Count
**Mata Kuliah:** Big Data Analysis  
**Nama:** Maulana  
**Cluster:** NameNode .201, Worker .202-.218, node cadangan .219  
**Hadoop:** 3.5.0  
**Java:** 17  

---

## Tujuan Praktikum

1. Membuat satu file teks sintetis berisi kata dengan ukuran minimal 10 GB, lalu menyimpannya di HDFS.
2. Mengatur HDFS High Availability (HA) agar NameNode .219 dapat mengambil alih layanan NameNode dari .201.
3. Membuat program MapReduce yang menghitung token **Error** dan **Bom**, lalu mengemas program menjadi file JAR.

Panduan ini mengikuti topologi PC lab. Perintah terminal dijalankan di Ubuntu pada PC lab, bukan di laptop Maul.

---

## Konsep Penting Sebelum Praktik

### Secondary NameNode dan Standby NameNode

Secondary NameNode biasa membuat checkpoint dengan menggabungkan fsimage dan edits. Ia bukan NameNode cadangan yang otomatis mengambil alih saat NameNode utama mati. Untuk failover, Hadoop memakai dua NameNode dalam konfigurasi HA: satu berstatus Active dan satu berstatus Standby. Standby mengikuti perubahan metadata melalui JournalNode dan dapat dipromosikan menjadi Active. Saat HA berjalan, Standby NameNode juga menangani checkpoint sehingga Secondary NameNode terpisah tidak diperlukan. [Dokumentasi HDFS User Guide](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html), [HDFS HA dengan QJM](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

Karena itu, istilah “Secondary NameNode .219” pada tugas ini diterapkan sebagai **Standby NameNode .219** setelah HA dikonfigurasi. Jangan menyalin fsimage dan edits secara manual untuk mempromosikan Secondary NameNode; gunakan mekanisme HA supaya metadata tetap konsisten.

### Gambaran Topologi HA

| IP | Peran setelah konfigurasi HA |
|---|---|
| 192.168.110.201 | NameNode nn1, awalnya Active; ResourceManager tetap di sini |
| 192.168.110.219 | NameNode nn2, awalnya Standby |
| 192.168.110.202 | DataNode + NodeManager + JournalNode |
| 192.168.110.203 | DataNode + NodeManager + JournalNode |
| 192.168.110.204 | DataNode + NodeManager + JournalNode |
| 192.168.110.205-.218 | DataNode + NodeManager |

HDFS HA dengan Quorum Journal Manager (QJM) memerlukan sedikitnya tiga JournalNode. JournalNode boleh berjalan bersama daemon Hadoop lain, sehingga praktikum menempatkannya pada worker .202-.204. [Dokumentasi HDFS HA dengan QJM](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

> **Batas simulasi:** failover HDFS hanya memindahkan peran NameNode. ResourceManager masih berada di .201. Jika seluruh PC .201 dimatikan, layanan YARN juga ikut berhenti dan perlu konfigurasi HA tersendiri. Untuk praktikum ini, simulasi utama menghentikan proses NameNode saja agar layanan YARN tetap hidup.

### Prasyarat

- Hadoop 3.5.0 dan Java 17 tersedia pada .201, .202-.218, dan .219. Hadoop 3.5 mendukung Java 17. [Ikhtisar Apache Hadoop 3.5.0](https://hadoop.apache.org/docs/r3.5.0/index.html)
- User lab adalah bigdata2026 dan dapat menjalankan SSH tanpa password dari .201 ke seluruh node.
- PC .219 memiliki instalasi Hadoop yang sama dan dapat membaca konfigurasi dari /opt/hadoop/etc/hadoop.
- HDFS normal sebelum mulai: NameNode aktif dan 17 DataNode terhubung.
- Untuk menyimpan file 10 GiB dengan replikasi 3, siapkan sekitar 30 GiB kapasitas HDFS bebas atau lebih.

Cek versi dan kondisi awal dari .201:

```bash
export HADOOP_HOME=/opt/hadoop # Select the installed Hadoop directory.
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH" # Prefer Hadoop 3.5 commands.
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 # Select Java 17 for Hadoop daemons.
hadoop version # Confirm the Hadoop version.
java -version # Confirm the Java runtime.
hdfs dfsadmin -report # Confirm the NameNode and DataNode health.
hdfs dfs -ls / # Confirm that HDFS is readable.
```

Jika HDFS belum sehat, perbaiki cluster lebih dulu. Jangan lanjut ke konfigurasi HA ketika ada NameNode atau DataNode yang gagal.

---

## TUGAS 1: Membuat File Teks Kata Minimal 10 GB

### Cara Kerja

Data dibuat secara sintetis dan dialirkan langsung ke HDFS. Dengan cara ini, file berukuran 10 GiB tidak perlu disimpan sementara di disk lokal worker. Isi setiap baris memiliki token Error dan Bom masing-masing satu kali. Total target 10 GiB biner, yaitu 10.737.418.240 byte, sehingga ukurannya juga melampaui 10 GB desimal.

### Membuat File di HDFS

Jalankan dari worker yang memiliki client HDFS aktif. Perintah hdfs dfs -put - membaca data dari stdin dan menulisnya ke HDFS. [Panduan FileSystem Shell Hadoop](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html)

```bash
hdfs dfs -mkdir -p /praktikum/data # Create the HDFS directory for the dataset.
set -o pipefail # Return a failure if the text generator or HDFS upload fails.
python3 - 10737418240 <<'PY' | hdfs dfs -put - /praktikum/data/error-bom-10g.txt # Stream generated text to HDFS.
import sys # Read the target byte count and write text to standard output.
target_bytes = int(sys.argv[1]) # Set the minimum output size to 10 GiB.
line = b"Error Bom Hadoop HDFS MapReduce NameNode DataNode cluster" + bytes([10]) # Define one newline-terminated text record.
chunk = line * 10000 # Build a reusable chunk of complete text records.
written_bytes = 0 # Track the number of generated bytes.
while written_bytes < target_bytes: # Continue until the file reaches the requested minimum size.
    sys.stdout.buffer.write(chunk) # Send one text chunk to the HDFS upload process.
    written_bytes += len(chunk) # Update the generated byte count.
print(f"Generated {written_bytes} bytes and {written_bytes // len(line)} lines.", file=sys.stderr) # Report progress outside the HDFS data stream.
PY
```

Satu baris berisi Error dan Bom masing-masing satu kali. Karena generator menulis kelipatan 10.000 baris utuh, hasil yang diharapkan adalah **185.130.000 kemunculan Error** dan **185.130.000 kemunculan Bom**.

Jika file dengan nama tujuan sudah ada, pilih nama tujuan baru sebelum menjalankan generator. Perintah put tidak menimpa file yang sudah ada secara default.

### Verifikasi File

```bash
hdfs dfs -du -s -h /praktikum/data/error-bom-10g.txt # Check the logical file size stored in HDFS.
hdfs dfs -cat /praktikum/data/error-bom-10g.txt | head -n 5 # Inspect the first five text records.
hdfs fsck /praktikum/data/error-bom-10g.txt -files -blocks -locations # Check file blocks and their DataNode locations.
```

Pastikan ukuran logis file sedikitnya 10 GiB. Dengan replikasi 3, kebutuhan ruang fisik kira-kira tiga kali ukuran logis file.

---

## TUGAS 2: Turnover NameNode .201 ke .219 dengan HDFS HA

### Catatan Keselamatan

Konfigurasi HA mengubah cara semua client dan DataNode menemukan NameNode, jadi lakukan saat ada waktu pemeliharaan cluster.

- Buat salinan file konfigurasi dan metadata NameNode sebelum mengubah cluster.
- Jangan menjalankan hdfs namenode -format pada cluster yang sudah berisi data.
- Jangan menyalin fsimage atau edits secara manual dari Secondary NameNode ke folder NameNode.
- Jangan menghapus direktori metadata HDFS saat proses turnover.
- Pastikan tiga JournalNode .202-.204 dapat saling dijangkau dari kedua NameNode.

### 1. Simpan Backup dan Hentikan Layanan

Jalankan dari .201:

```bash
mkdir -p "$HOME/backup-pre-ha" # Create a directory for pre-HA backups.
cp -a /opt/hadoop/etc/hadoop/core-site.xml "$HOME/backup-pre-ha/" # Save the current core-site.xml.
cp -a /opt/hadoop/etc/hadoop/hdfs-site.xml "$HOME/backup-pre-ha/" # Save the current hdfs-site.xml.
hdfs dfsadmin -report # Record the current DataNode count before maintenance.
hdfs dfsadmin -safemode get # Confirm that HDFS is not in an unexpected safe-mode state.
```

Simpan konfigurasi terlebih dahulu. Hentikan YARN dan HDFS, lalu arsipkan metadata NameNode setelah proses berhenti:

```bash
/opt/hadoop/sbin/stop-yarn.sh # Stop YARN jobs before the HDFS configuration change.
/opt/hadoop/sbin/stop-dfs.sh # Stop NameNode, Secondary NameNode, and DataNode daemons.
tar -czf "$HOME/backup-pre-ha/namenode-metadata.tgz" -C /opt/hadoop/dfs name # Archive consistent NameNode metadata after daemons are stopped.
```


### 2. Atur Konfigurasi HA

Edit /opt/hadoop/etc/hadoop/hdfs-site.xml pada .201. Pertahankan property lama untuk direktori NameNode dan DataNode; hapus property Secondary NameNode lama, lalu tambahkan property HA berikut di dalam tag configuration.

```xml
<property> <!-- Define the logical HDFS namespace. -->
  <name>dfs.nameservices</name> <!-- Set the nameservice property. -->
  <value>labcluster</value> <!-- Clients will use hdfs://labcluster. -->
</property> <!-- End the nameservice property. -->
<property> <!-- Define both NameNode service IDs. -->
  <name>dfs.ha.namenodes.labcluster</name> <!-- Set the HA NameNode list. -->
  <value>nn1,nn2</value> <!-- Map nn1 to .201 and nn2 to .219. -->
</property> <!-- End the NameNode list property. -->
<property> <!-- Set the RPC address for the current master. -->
  <name>dfs.namenode.rpc-address.labcluster.nn1</name> <!-- Identify the nn1 RPC endpoint. -->
  <value>192.168.110.201:9000</value> <!-- Keep the existing master RPC port. -->
</property> <!-- End the nn1 RPC property. -->
<property> <!-- Set the RPC address for the standby candidate. -->
  <name>dfs.namenode.rpc-address.labcluster.nn2</name> <!-- Identify the nn2 RPC endpoint. -->
  <value>192.168.110.219:9000</value> <!-- Use .219 for the second NameNode. -->
</property> <!-- End the nn2 RPC property. -->
<property> <!-- Set the web address for the current master. -->
  <name>dfs.namenode.http-address.labcluster.nn1</name> <!-- Identify the nn1 web endpoint. -->
  <value>192.168.110.201:9870</value> <!-- Keep the existing NameNode UI port. -->
</property> <!-- End the nn1 web property. -->
<property> <!-- Set the web address for the standby candidate. -->
  <name>dfs.namenode.http-address.labcluster.nn2</name> <!-- Identify the nn2 web endpoint. -->
  <value>192.168.110.219:9870</value> <!-- Use the standard NameNode UI port. -->
</property> <!-- End the nn2 web property. -->
<property> <!-- Configure the three-node edits quorum. -->
  <name>dfs.namenode.shared.edits.dir</name> <!-- Select JournalNodes as shared edit storage. -->
  <value>qjournal://192.168.110.202:8485;192.168.110.203:8485;192.168.110.204:8485/labcluster</value> <!-- Keep the journal ID equal to the nameservice. -->
</property> <!-- End the shared edits property. -->
<property> <!-- Tell HDFS clients how to locate the Active NameNode. -->
  <name>dfs.client.failover.proxy.provider.labcluster</name> <!-- Set the client failover provider. -->
  <value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value> <!-- Use Hadoop's built-in provider. -->
</property> <!-- End the client provider property. -->
<property> <!-- Fence a previous Active NameNode during coordinated failover. -->
  <name>dfs.ha.fencing.methods</name> <!-- Select the remote SSH fencing method. -->
  <value>sshfence&#10;shell(/bin/true)</value> <!-- Try SSH fencing, then use the QJM-backed fallback. -->
</property> <!-- End the fencing property. -->
<property> <!-- Point sshfence to the private key used by the Hadoop service account. -->
  <name>dfs.ha.fencing.ssh.private-key-files</name> <!-- Set the fencing key path. -->
  <value>/home/bigdata2026/.ssh/id_ed25519</value> <!-- Replace this example if the lab key has another name. -->
</property> <!-- End the fencing key property. -->
<property> <!-- Set the local directory used by JournalNode daemons. -->
  <name>dfs.journalnode.edits.dir</name> <!-- Declare JournalNode storage. -->
  <value>/opt/hadoop/dfs/journalnode</value> <!-- Use a local path available on .202-.204. -->
</property> <!-- End the JournalNode directory property. -->
```

Jika nama SSH key bukan id_ed25519, ganti value pada dfs.ha.fencing.ssh.private-key-files dengan path absolut key yang benar. Pastikan user bigdata2026 dapat SSH tanpa password dari .201 ke .219 dan dari .219 ke .201. Jangan mengaktifkan failover otomatis sebelum fencing diuji.

Edit core-site.xml dan arahkan client ke nama layanan logis, bukan ke alamat satu NameNode:

```xml
<property> <!-- Set the logical default HDFS address. -->
  <name>fs.defaultFS</name> <!-- Select the default filesystem property. -->
  <value>hdfs://labcluster</value> <!-- Let Hadoop resolve the Active NameNode through HA. -->
</property> <!-- End the default filesystem property. -->
```

Jangan mengganti property YARN atau direktori penyimpanan DataNode yang sudah berjalan. Di HA, .219 adalah NameNode Standby, bukan Secondary NameNode. Jangan menjalankan daemon secondarynamenode setelah perubahan ini.

### 3. Sebarkan Konfigurasi ke Semua Node

Dari .201, kirim core-site.xml dan hdfs-site.xml ke semua worker dan .219. File pada .201 sudah diperbarui secara lokal.

```bash
for i in $(seq 202 218); do # Visit each worker node.
  scp /opt/hadoop/etc/hadoop/core-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.$i:/opt/hadoop/etc/hadoop/ # Copy the HA configuration to this worker.
done # Finish distributing configuration to workers.
scp /opt/hadoop/etc/hadoop/core-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml bigdata2026@192.168.110.219:/opt/hadoop/etc/hadoop/ # Copy the HA configuration to the standby candidate.
```

Periksa bahwa nilai fs.defaultFS dan daftar NameNode pada semua node sama. File workers tetap memuat .202-.218; jangan masukkan .219 ke daftar worker kecuali PC itu memang juga akan menjadi DataNode.

### 4. Jalankan JournalNode dan Inisialisasi Standby

Mulai JournalNode pada .202-.204:

```bash
for i in 202 203 204; do # Visit the three JournalNode hosts.
  ssh bigdata2026@192.168.110.$i "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start journalnode" # Start one JournalNode daemon.
done # Finish starting the JournalNode quorum.
```

Setelah tiga JournalNode aktif, jalankan inisialisasi shared edits satu kali di .201. Perintah ini menyalin edit log NameNode yang sudah ada ke JournalNode; ini bukan format NameNode.

```bash
hdfs namenode -initializeSharedEdits # Seed the JournalNode quorum from the existing NameNode edits.
```

Lalu bootstrap direktori metadata NameNode baru di .219 dari .201:

```bash
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs namenode -bootstrapStandby" # Copy the existing namespace metadata into the unformatted standby.
```

Jangan jalankan bootstrapStandby jika .219 sudah pernah dipakai sebagai NameNode dan menyimpan metadata penting. Untuk praktikum ini, .219 harus menjadi node standby baru yang kosong atau telah disiapkan sesuai dokumentasi HA.

### 5. Mulai HA dalam Mode Manual

Mulai NameNode pada .201 dan .219:

```bash
hdfs --daemon start namenode # Start the first HA NameNode on .201.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start namenode" # Start the second HA NameNode on .219.
hdfs haadmin -getAllServiceState # Confirm that both NameNodes are reachable.
```

NameNode HA yang baru mulai akan berstatus Standby. Jika keduanya Standby, jadikan nn1 aktif untuk kondisi awal praktikum:

```bash
hdfs haadmin -transitionToActive nn1 # Make .201 Active only after confirming both NameNodes are Standby.
hdfs haadmin -getAllServiceState # Confirm nn1 is active and nn2 is standby.
```

Mulai kembali DataNode dan YARN:

```bash
for i in $(seq 202 218); do # Visit every worker.
  ssh bigdata2026@192.168.110.$i "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start datanode" # Register the DataNode with both NameNodes.
done # Finish starting DataNodes.
/opt/hadoop/sbin/start-yarn.sh # Start the existing ResourceManager and NodeManagers.
hdfs dfsadmin -report # Confirm that the 17 DataNodes are live.
hdfs dfs -ls / # Confirm that the logical HDFS path works.
```

### 6. Simulasikan NameNode .201 Gagal

Mode manual tidak mendeteksi kegagalan sendiri. Setelah nn1 berhenti, operator harus menjalankan perintah failover dari client Hadoop yang masih aktif, misalnya .219. Fallback shell(/bin/true) tidak menghentikan proses NameNode lama; QJM mencegah penulis kedua, jadi jangan simulasikan partisi jaringan.

Untuk simulasi awal yang terkendali, hentikan hanya daemon NameNode pada .201:

```bash
hdfs --daemon stop namenode # Stop the Active NameNode process while leaving YARN on .201 running.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs haadmin -failover nn1 nn2" # Promote nn2 from the reachable standby host.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs haadmin -getAllServiceState" # Confirm nn2 is active.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs dfs -ls /" # Confirm HDFS works through labcluster.
```

Target status: nn2 berstatus Active. Saat proses nn1 berhenti, perintah status dapat melaporkan nn1 tidak terjangkau. Setelah .201 dinyalakan kembali, nn1 harus bergabung sebagai Standby.

Buka UI NameNode .219 di http://192.168.110.219:9870 untuk melihat status Active. Karena alamat HDFS client memakai hdfs://labcluster, worker tidak perlu mengganti alamat setiap kali Active NameNode berpindah.

Untuk mengembalikan .201 sebagai Active, mulai lagi NameNode .201. Pastikan statusnya Standby, lalu lakukan failover terkoordinasi:

```bash
hdfs --daemon start namenode # Restart .201 as a Standby NameNode.
hdfs haadmin -getAllServiceState # Check the state before failback.
hdfs haadmin -failover nn2 nn1 # Move the Active role back to .201.
hdfs haadmin -getAllServiceState # Confirm nn1 is active again.
```

### Failover Otomatis (Opsional)

Mode otomatis hanya berlaku jika ZooKeeper quorum sudah dipasang, berjalan, dan teruji pada tiga host. Instalasi Hadoop saja belum membuktikan ZooKeeper tersedia. Failover otomatis menggunakan ZooKeeper dan ZKFailoverController (ZKFC); tanpa komponen tersebut, HDFS hanya melakukan failover manual. [Dokumentasi HDFS HA dengan QJM](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

Jika ZooKeeper sudah tersedia di .202-.204, tambahkan property berikut. Jangan tambahkan property ini sebelum ZooKeeper quorum benar-benar aktif.

Perpindahan dari mode manual ke otomatis perlu downtime. Hentikan YARN dan HDFS, edit property berikut, sebarkan konfigurasi baru ke semua node, lalu lanjutkan restart daemon.
[Dokumentasi Apache menyatakan konfigurasi otomatis tidak dapat diaktifkan saat cluster sedang berjalan.](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

```bash
/opt/hadoop/sbin/stop-yarn.sh # Stop YARN before changing the failover mode.
/opt/hadoop/sbin/stop-dfs.sh # Stop HDFS daemons before changing HA configuration.
```

Tambahkan ke hdfs-site.xml:

```xml
<property> <!-- Enable automatic NameNode failover. -->
  <name>dfs.ha.automatic-failover.enabled</name> <!-- Select the HA automatic failover flag. -->
  <value>true</value> <!-- Let ZKFC coordinate NameNode state changes. -->
</property> <!-- End the automatic failover property. -->
```

Tambahkan ke core-site.xml:

```xml
<property> <!-- Point ZKFC clients to the three-node ZooKeeper quorum. -->
  <name>ha.zookeeper.quorum</name> <!-- Select the ZooKeeper connection list. -->
  <value>192.168.110.202:2181,192.168.110.203:2181,192.168.110.204:2181</value> <!-- Use the lab ZooKeeper hosts. -->
</property> <!-- End the ZooKeeper quorum property. -->
```

Setelah konfigurasi tersebar dan ZooKeeper quorum aktif, mulai kembali JournalNode seperti langkah 4. Jangan ulangi initializeSharedEdits atau bootstrapStandby pada cluster HA yang sudah terbentuk. Lalu pada .201 format state HDFS di ZooKeeper satu kali, mulai kedua NameNode, dan aktifkan ZKFC:

```bash
hdfs zkfc -formatZK # Initialize HDFS failover state in a fresh ZooKeeper namespace only once.
hdfs --daemon start namenode # Start the NameNode on .201.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start namenode" # Start the NameNode on .219.
hdfs --daemon start zkfc # Start ZKFC on .201.
ssh bigdata2026@192.168.110.219 "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start zkfc" # Start ZKFC on .219.
for i in $(seq 202 218); do # Visit each worker.
  ssh bigdata2026@192.168.110.$i "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs --daemon start datanode" # Restart its DataNode.
done # Finish restarting DataNodes.
/opt/hadoop/sbin/start-yarn.sh # Restart the ResourceManager and NodeManagers.
hdfs haadmin -getAllServiceState # Confirm that one NameNode is Active and the other is Standby.
```

ZKFC memilih NameNode Active, jadi jangan jalankan perintah transitionToActive. Untuk simulasi, hentikan daemon NameNode .201 dan pastikan nn2 berubah menjadi Active. Jika failover gagal, periksa UI NameNode serta log ZKFC dan NameNode. [Verifikasi automatic failover Hadoop](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)

---

## TUGAS 3: MapReduce Word Count untuk Error dan Bom

### Alur Program

Mapper membaca setiap baris, memecah baris berdasarkan spasi, lalu mengirim pasangan key-value untuk token yang cocok: (Error, 1) atau (Bom, 1). Combiner mengurangi jumlah data yang dikirim dari Mapper ke Reducer. Reducer menjumlahkan semua nilai untuk setiap kata. Pola ini mengikuti contoh WordCount resmi Hadoop. [MapReduce Tutorial Hadoop 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)

Kode menghitung token yang cocok persis dengan huruf besar-kecil yang sama. Generator sebelumnya menghasilkan Error dan Bom tanpa tanda baca, sehingga hasilnya dapat dibandingkan dengan angka target.

### Buat Source Java

Jalankan pada node yang memiliki Hadoop 3.5 dan JDK 17, misalnya .201:

```bash
mkdir -p "$HOME/wordcount-error-bom/src" "$HOME/wordcount-error-bom/build" # Create source and compiled-class directories.
cd "$HOME/wordcount-error-bom" # Use the project directory.
nano src/WordCountErrorBom.java # Create the Java source file with the code below.
```

Isi file WordCountErrorBom.java:

```java
import java.io.IOException; // Import checked exceptions used by mapper and reducer methods.
import java.util.StringTokenizer; // Import the whitespace-based token splitter.
import org.apache.hadoop.conf.Configured; // Provide Hadoop configuration to the job.
import org.apache.hadoop.fs.Path; // Represent HDFS input and output paths.
import org.apache.hadoop.io.LongWritable; // Represent 64-bit counts in Hadoop serialization.
import org.apache.hadoop.io.Text; // Represent words in Hadoop serialization.
import org.apache.hadoop.mapreduce.Job; // Configure and submit the MapReduce job.
import org.apache.hadoop.mapreduce.Mapper; // Define the map stage.
import org.apache.hadoop.mapreduce.Reducer; // Define the reduce stage.
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat; // Connect HDFS input files to the job.
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat; // Connect the job output to HDFS.
import org.apache.hadoop.util.Tool; // Define a configurable Hadoop command-line application.
import org.apache.hadoop.util.ToolRunner; // Run the application with Hadoop configuration options.
public class WordCountErrorBom extends Configured implements Tool { // Define the MapReduce application entry point.
  public static class TokenizerMapper extends Mapper<LongWritable, Text, Text, LongWritable> { // Map matching words to counts.
    private static final LongWritable ONE = new LongWritable(1L); // Reuse the value one for each matching token.
    @Override // Mark this method as the Hadoop Mapper override.
    protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException { // Process one input line.
      StringTokenizer tokens = new StringTokenizer(line.toString()); // Split the line wherever whitespace appears.
      while (tokens.hasMoreTokens()) { // Continue until every token has been checked.
        String token = tokens.nextToken(); // Read the next word from the line.
        if ("Error".equals(token) || "Bom".equals(token)) { // Keep only the two requested exact tokens.
          context.write(new Text(token), ONE); // Emit the matching word with a count of one.
        } // End the exact-token filter.
      } // End the token loop.
    } // End the mapper method.
  } // End the mapper class.
  public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> { // Sum counts for each word.
    @Override // Mark this method as the Hadoop Reducer override.
    protected void reduce(Text word, Iterable<LongWritable> counts, Context context) throws IOException, InterruptedException { // Process one word and its counts.
      long total = 0L; // Start the total at zero.
      for (LongWritable count : counts) { // Visit each partial count for this word.
        total += count.get(); // Add the partial count to the total.
      } // End the partial-count loop.
      context.write(word, new LongWritable(total)); // Emit the final count for this word.
    } // End the reducer method.
  } // End the reducer class.
  @Override // Mark this method as the Hadoop Tool override.
  public int run(String[] args) throws Exception { // Configure and execute the MapReduce job.
    if (args.length != 2) { // Require one HDFS input path and one HDFS output path.
      System.err.println("Usage: WordCountErrorBom <input> <output>"); // Explain the expected command-line arguments.
      return 2; // Return a usage-error status.
    } // End the argument-count check.
    Job job = Job.getInstance(getConf(), "word-count-error-bom"); // Create the job with the active Hadoop configuration.
    job.setJarByClass(WordCountErrorBom.class); // Tell Hadoop which JAR contains the application.
    job.setMapperClass(TokenizerMapper.class); // Assign the token-filtering Mapper.
    job.setCombinerClass(SumReducer.class); // Sum mapper output locally before the shuffle.
    job.setReducerClass(SumReducer.class); // Assign the final word-count Reducer.
    job.setMapOutputKeyClass(Text.class); // Set the Mapper output key type.
    job.setMapOutputValueClass(LongWritable.class); // Set the Mapper output count type.
    job.setOutputKeyClass(Text.class); // Set the final output key type.
    job.setOutputValueClass(LongWritable.class); // Set the final output count type.
    job.setNumReduceTasks(1); // Write both word counts into one reducer output file.
    FileInputFormat.addInputPath(job, new Path(args[0])); // Register the HDFS input path.
    FileOutputFormat.setOutputPath(job, new Path(args[1])); // Register a new HDFS output directory.
    return job.waitForCompletion(true) ? 0 : 1; // Return success only when the job completes successfully.
  } // End the job configuration method.
  public static void main(String[] args) throws Exception { // Provide the Java application entry point.
    System.exit(ToolRunner.run(new WordCountErrorBom(), args)); // Start the job and return its status to the shell.
  } // End the application entry point.
} // End the WordCountErrorBom application.
```

### Compile dan Kemas Menjadi JAR

Hadoop menyediakan classpath untuk compile source yang memakai API MapReduce. JAR yang dibuat hanya memuat class praktikum; runtime Hadoop menyediakan library Hadoop. [Hadoop Commands Guide](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/CommandsManual.html), [MapReduce Tutorial](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)

```bash
javac -classpath "$(hadoop classpath)" -d build src/WordCountErrorBom.java # Compile the source against the installed Hadoop libraries.
jar -cf wordcount-error-bom.jar -C build . # Package the compiled classes into a runnable JAR.
jar -tf wordcount-error-bom.jar # Confirm that the application classes are in the JAR.
```

### Jalankan Job MapReduce

Pastikan YARN aktif dan direktori output belum ada. Hadoop menolak output ke direktori yang sudah ada, jadi gunakan nama run baru saat mengulang job.

```bash
yarn node -list # Confirm that the worker NodeManagers are available.
hadoop jar "$HOME/wordcount-error-bom/wordcount-error-bom.jar" WordCountErrorBom /praktikum/data/error-bom-10g.txt /praktikum/output/error-bom-run1 # Submit the JAR to YARN.
hdfs dfs -cat /praktikum/output/error-bom-run1/part-r-00000 # Read the final word counts from HDFS.
```

Hasil yang diharapkan:

```text
Bom	185130000
Error	185130000
```

Jika nilai berbeda, periksa ukuran dan isi dataset, pastikan file input yang diproses benar, dan pastikan kode dijalankan tanpa perubahan pada token filter.

---

## Bukti Praktikum yang Dikumpulkan

- Tangkapan layar ukuran file HDFS yang mencapai minimal 10 GiB.
- Output hdfs fsck yang menunjukkan blok file dan lokasi DataNode.
- Output hdfs haadmin -getAllServiceState sebelum dan sesudah failover.
- UI NameNode .219 yang menampilkan status Active setelah turnover.
- Source Java, file JAR, status job YARN, dan output hitungan Error/Bom.
- Catatan bahwa ResourceManager tetap berada di .201 sehingga uji ini membuktikan failover HDFS, bukan failover YARN.

---

## Troubleshooting

- **Put gagal karena file sudah ada:** gunakan nama file baru atau hapus hanya file tugas yang memang ingin diganti.
- **Ukuran file kurang dari 10 GiB:** ulangi generator ke path HDFS baru dan periksa nilai byte melalui hdfs dfs -du -s.
- **DataNode tidak terdaftar:** cek koneksi jaringan, Java 17, konfigurasi HDFS yang tersebar, dan log DataNode.
- **Standby tidak bisa bootstrap:** cek JournalNode .202-.204, shared edits URI, hak akses direktori NameNode .219, dan kesamaan konfigurasi.
- **Failover gagal karena fencing:** cek passwordless SSH dua arah, path private key, hak akses user bigdata2026, dan port RPC.
- **HDFS client tidak menemukan NameNode:** pastikan seluruh client memakai fs.defaultFS hdfs://labcluster dan file konfigurasi sudah tersebar.
- **Job gagal karena output sudah ada:** pilih direktori output baru, misalnya /praktikum/output/error-bom-run2.
- **Job gagal setelah .201 benar-benar mati:** ResourceManager pada .201 juga mati; kembalikan ResourceManager atau konfigurasi YARN HA terpisah sebelum menjalankan job.

---

## Referensi

1. Apache Software Foundation. [Apache Hadoop 3.5.0 Overview](https://hadoop.apache.org/docs/r3.5.0/index.html).
2. Apache Software Foundation. [HDFS Users Guide 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html).
3. Apache Software Foundation. [HDFS High Availability Using the Quorum Journal Manager 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html).
4. Apache Software Foundation. [Hadoop FileSystem Shell Guide 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/FileSystemShell.html).
5. Apache Software Foundation. [Hadoop Commands Guide 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/CommandsManual.html).
6. Apache Software Foundation. [MapReduce Tutorial 3.5.0](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html).

---

*Panduan praktikum ini disusun untuk membantu pelaksanaan tugas Big Data Analysis pada cluster PC lab.*








