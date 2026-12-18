# Panduan Prosedur Instalasi Hadoop Cluster (18 PC)

Halo Maul! Dokumen ini adalah panduan langkah demi langkah (teks prosedur) untuk melakukan instalasi Hadoop secara massal pada 18 PC Lab Big Data. Panduan ini dibuat agar lebih mudah diikuti layaknya sebuah resep atau manual instalasi.

## 1. Tujuan
Membangun klaster Hadoop yang terdiri dari 1 PC Master dan 17 PC Worker untuk kebutuhan praktikum Big Data secara otomatis menggunakan skrip yang sudah disediakan.

## 2. Gambaran Singkat & Topologi

Sebelum memulai, mari kita pahami peran masing-masing PC terlebih dahulu:
- **Master (IP: 192.168.110.201)**: Ibarat **ketua kelas**, tugasnya memegang daftar anggota (NameNode) dan membagi tugas (ResourceManager). Semua perintah instalasi massal akan dijalankan dari PC Master ini.
- **Worker (IP: 192.168.110.202 - .218)**: Ibarat **anggota kelas**, tugasnya menyimpan data (DataNode) dan mengerjakan tugas (NodeManager) yang diberikan oleh ketua kelas.

**Informasi Penting Sebelum Memulai:**
- **User:** `bigdata2026`
- **Sistem Operasi:** Ubuntu 26.04.1 LTS
- **Versi Hadoop:** 3.5.0
- **Versi Java:** Java 17 
  *(Kenapa Java 17? Karena dokumentasi resmi Hadoop mensyaratkan Java 17 agar sistem inti / daemon Hadoop dapat berjalan tanpa gagal).*

---

## 3. Langkah-langkah Instalasi

> **PENTING:** Seluruh perintah pada langkah 1 sampai 6 di bawah ini **harus dijalankan dari terminal PC Master (IP .201)** menggunakan user `bigdata2026`.

### Langkah 0: Inisialisasi Manual (Satu Kali di Setiap PC Worker)
Langkah ini adalah tahap di mana kita akan mengaktifkan akses remote (SSH) pada seluruh Worker. Karena Worker belum bisa dikontrol dari jarak jauh, Maul harus menyiapkan file di Master, lalu mendatangi PC Worker satu per satu secara fisik.

**Bagian A: Siapkan File Server di PC Master**
1. Buka terminal pada **PC Master** (`.201`).
2. Masuk ke dalam folder skrip:
   ```bash
   cd lab-cluster-18pc
   ```
3. Buat salinan file agar namanya sesuai dengan yang dicari oleh Worker:
   ```bash
   cp 0-bootstrap-init.sh bootstrap-init.sh
   ```
4. Jalankan *file server* sederhana menggunakan Python di port 80 (membutuhkan akses sudo):
   ```bash
   sudo python3 -m http.server 80
   ```
   *(Biarkan terminal ini tetap terbuka dan menyala selama Maul mengerjakan Bagian B di bawah).*

**Bagian B: Eksekusi di PC Worker**
1. Datangi setiap PC Worker secara langsung (dari PC IP `.202` sampai `.218`).
2. Buka terminal pada PC Worker tersebut.
3. Ketikkan perintah berikut dan tekan Enter:
   ```bash
   curl http://192.168.110.201/bootstrap-init.sh | sudo bash
   ```
   *(Penjelasan: Perintah ini akan mengunduh skrip dari PC Master tadi, lalu menginstal SSH, menyiapkan akun, dan membuka firewall pada PC Worker ini).*

**Bagian C: Matikan Server di Master**
1. Jika ke-17 PC Worker sudah selesai diproses, kembali ke terminal **PC Master** tadi.
2. Tekan kombinasi tombol `Ctrl + C` pada keyboard untuk mematikan *file server* Python.

### Langkah 1: Mengatur IP Menjadi Statis
Setelah semua PC Worker memiliki akses SSH, kita harus membuat alamat IP mereka tetap (statis) agar Master tidak kebingungan mencari anggotanya saat alamat IP berubah-ubah.

1. Buka terminal pada **PC Master** (`.201`).
2. Masuk ke dalam folder yang berisi skrip instalasi:
   ```bash
   cd lab-cluster-18pc
   ```
3. Berikan izin eksekusi untuk semua file skrip agar bisa dijalankan:
   ```bash
   chmod +x *.sh
   ```
4. Jalankan skrip pengaturan IP:
   ```bash
   export LAB_USER=bigdata2026
   ./1-provision-network.sh
   ```
   *(Catatan: Maul akan diminta memasukkan password satu kali di sini. Skrip ini akan memberikan 'kunci duplikat' (SSH Key) ke seluruh Worker, sehingga Master nantinya bisa langsung masuk tanpa ditanya password lagi).*

### Langkah 2: Pemasangan Komponen Dasar (Base Layer)
Langkah ini akan menyelaraskan pengaturan nama komputer dan menginstal perangkat lunak pendukung dasar seperti Java dan Python ke seluruh Worker.

1. Pada terminal Master, jalankan:
   ```bash
   ./2-setup-base.sh
   ```

### Langkah 3: Pemasangan Hadoop 3.5.0
Langkah ini akan mengunduh file sistem Hadoop satu kali di Master, lalu mengirimkannya (seperti membagikan fotokopi tugas) ke seluruh Worker melalui jaringan lokal.

1. Pada terminal Master, jalankan:
   ```bash
   ./3-install-hadoop.sh
   ```

### Langkah 4: Menyalakan Cluster Hadoop
Sekarang Hadoop sudah terpasang di semua PC, saatnya untuk menyalakan sistem klaster tersebut secara bersamaan.

1. Pada terminal Master, jalankan:
   ```bash
   ./4-start-cluster.sh
   ```
   *(Penjelasan: Skrip ini akan merapikan dan memformat sistem penyimpanan Hadoop (HDFS) untuk pertama kalinya, lalu menyalakan seluruh layanan pengolahan).*

### Langkah 5: Memeriksa Keberhasilan Instalasi (Verifikasi)
Untuk memastikan tidak ada Worker yang gagal menyala atau tidak terhubung, kita perlu melakukan absen massal.

1. Pada terminal Master, jalankan skrip verifikasi:
   ```bash
   ./5-verify-cluster.sh
   ```
2. Baca hasil laporan absennya dengan mengetik:
   ```bash
   cat report.csv
   ```
   *(Indikator keberhasilan: Pastikan ada 18 komputer dengan keterangan `ping ok` dan `ssh ok`, serta terlihat 17 Worker dengan status `RUNNING`).*

### Langkah 6: Membuka Akses Tampilan Web (UI) ke Seluruh Komputer
Langkah terakhir ini berfungsi agar tampilan web Hadoop bisa diakses dengan mudah oleh para praktikan melalui browser di PC Worker mana pun, tidak terbatas hanya pada PC Master.

1. Pada terminal Master, jalankan:
   ```bash
   ./6-fix-namenode-ui.sh
   ```

---

## 4. Cara Penggunaan Sehari-hari

Selamat Maul, instalasi klasternya sudah berhasil! Berikut adalah "tombol on/off" yang sering Maul butuhkan sehari-hari pada **PC Master**:

**Untuk Menyalakan Klaster (Start):**
```bash
/opt/hadoop/sbin/start-dfs.sh
/opt/hadoop/sbin/start-yarn.sh
```

**Untuk Mematikan Klaster (Stop):**
```bash
/opt/hadoop/sbin/stop-yarn.sh
/opt/hadoop/sbin/stop-dfs.sh
```

**Untuk Memantau Lewat Browser (Tampilan Web):**
Buka browser dari PC mana saja di lab, dan ketik alamat berikut:
- **Cek Penyimpanan Data (HDFS):** `http://192.168.110.201:9870`
- **Cek Proses/Pekerjaan (YARN):** `http://192.168.110.201:8088`

---

## 5. Solusi Masalah Umum (Troubleshooting Cepat)

Jika ada kendala, jangan panik. Berikut beberapa masalah yang sering terjadi dan cara memperbaikinya:

- **Kendala:** Muncul error `ssh: connection refused` saat Master mencoba menyuruh Worker.
  **Solusi:** Artinya Master tidak diizinkan masuk secara remote. Ulangi kembali **Langkah 0** secara fisik pada PC Worker yang bermasalah tersebut, pastikan perintahnya berhasil.
  
- **Kendala:** DataNode (Worker) tidak terlihat di tampilan web (port 9870).
  **Solusi:** Pastikan setelan Java mengarah ke Java 17. Selain itu, pastikan keamanan jaringan (firewall) tidak sedang memblokir port yang dibutuhkan (Port 9000, 9864, dan 8088).

- **Kendala:** Tidak sengaja ter-format ulang.
  **Solusi:** Hindari melakukan format ulang jika sistem sudah berjalan. Apabila tidak sengaja, folder data di Worker (`dfs/data`) perlu dibersihkan terlebih dahulu lalu lakukan restart sistem Hadoop. *(Catatan: Data yang lama akan hilang)*.
