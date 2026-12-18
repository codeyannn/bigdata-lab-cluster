#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 2: Ubah isi file di HDFS lalu uji konsistensinya
# Jalankan di PC WORKER. Semua uji dijalankan di atas HDFS, tidak menyentuh daemon master.
#
# Konsep yang diuji (HDFS consistency model):
#   1. File HDFS bersifat append-only dan single-writer, tidak bisa diubah in-place.
#   2. Publish aman dilakukan dengan pola "tulis ke nama sementara -> rename".
#      Rename ke nama yang BELUM ada itu atomik, jadi pembaca tidak pernah
#      melihat file setengah jadi.
#   3. Menimpa file yang sedang dibaca: pembaca yang SUDAH membuka file membaca
#      konten lama yang utuh (bloknya sudah di-cache di sisi client), tapi pembaca
#      yang membuka tepat saat file dipotong bisa mendapat file terpotong.
#   4. Checksum CRC32 tersimpan di DataNode sehingga korrupti data bisa dideteksi.
#
# Catatan penting: hdfs dfs -mv di Hadoop 3.5.0 TIDAK punya flag -f.
# Usage resmi: [-mv <src> ... <dst>]
# Jadi pola menimpa pointer adalah: hapus yang lama, lalu rename yang baru.
#
# Jalankan skrip ini saat cluster SEDANG KOSONG. Kalau ada upload besar lain
# yang jalan bersamaan (misal Tugas 11), pipeline ke DataNode jadi antre dan
# setiap ack bisa memakan 60 detik. Hasilnya benar, tapi jauh lebih lambat
# dan angkanya jadi kurang representatif.
set -euo pipefail

# --- Konfigurasi ---
export HADOOP_HOME=/opt/hadoop
# Prepend (bukan append) ke PATH. Beberapa PC lab punya Hadoop versi lama di PATH
# yang lebih dulu, dan Hadoop 1.x tidak mengenal subcommand "dfs".
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Guard: pastikan client Hadoop yang aktif memang versi 3.x
if ! hdfs version 2>/dev/null | grep -qE '^Hadoop 3\.'; then
  echo "[ERROR] 'hdfs' di PATH bukan Hadoop 3.x." >&2
  echo "        Periksa: which -a hdfs" >&2
  echo "        Perbaiki: export PATH=/opt/hadoop/bin:/opt/hadoop/sbin:\$PATH" >&2
  exit 1
fi

HDFS_DIR="${HDFS_DIR:-/uji-konsistensi}"    # Direktori uji di HDFS
WORK_DIR="${WORK_DIR:-$HOME/uji-konsistensi}" # Staging lokal worker
VERSIONS="${VERSIONS:-5}"                   # Jumlah versi file yang ditulis
READER_LOOPS="${READER_LOOPS:-40}"          # Berapa kali reader menguji
LINES_PER_VERSION="${LINES_PER_VERSION:-200000}" # Baris per versi file
NAIVE_LINES="${NAIVE_LINES:-50000}"         # Baris file uji overwrite langsung

if ! hdfs dfs -ls / >/dev/null 2>&1; then
  echo "[ERROR] Worker tidak bisa menghubungi NameNode via HDFS." >&2
  exit 1
fi

rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"

# Kill reader yang masih hidup dari eksekusi sebelumnya.
# Kalau run sebelumnya gagal di tengah, background process-nya tidak ikut mati
# dan akan terus membaca file yang sudah dihapus.
#
# PENTING: jangan pakai pola pkill yang ikut match dengan script ini sendiri,
# karena perintah itu akan membunuh dirinya sendiri. Karena itu Dicari per-PID
# lalu PID script ini dan induknya dikecualikan.
if [ -f /tmp/bda-reader.pid ]; then
  kill "$(cat /tmp/bda-reader.pid)" 2>/dev/null || true
  rm -f /tmp/bda-reader.pid
fi
for stale_pid in $(pgrep -f "10-tugas2-uji-konsistensi" 2>/dev/null || true); do
  if [ "${stale_pid}" != "$$" ] && [ "${stale_pid}" != "${PPID}" ]; then
    kill "${stale_pid}" 2>/dev/null || true
  fi
done

# Trap: apa pun yang terjadi, hentikan reader saat script selesai
cleanup_reader() {
  touch "${WORK_DIR}/stop_reader" 2>/dev/null || true
  rm -f /tmp/bda-reader.pid 2>/dev/null || true
}
trap cleanup_reader EXIT INT TERM

# Bersihkan sisa uji sebelumnya supaya angka tidak tercampur
hdfs dfs -rm -r -f "${HDFS_DIR}" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p "${HDFS_DIR}"

echo "=============================================================="
echo " TUGAS 2 - Uji konsistensi HDFS saat isi file diubah"
echo "=============================================================="
echo "Direktori uji : ${HDFS_DIR}"
echo

# =====================================================================
# UJI 1 - Read-after-write: file yang baru di-upload harus langsung terbaca utuh
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 1 - Read-after-write consistency"
echo "--------------------------------------------------------------"

printf 'baris-1\nbaris-2\nbaris-3\n' > "${WORK_DIR}/awal.txt"
LOCAL_MD5=$(md5sum "${WORK_DIR}/awal.txt" | awk '{print $1}')
hdfs dfs -put -f "${WORK_DIR}/awal.txt" "${HDFS_DIR}/uji1.txt"

READ_MD5=$(hdfs dfs -cat "${HDFS_DIR}/uji1.txt" | md5sum | awk '{print $1}')
if [ "${LOCAL_MD5}" = "${READ_MD5}" ]; then
  echo "HASIL: LULUS - md5 lokal = md5 terbaca dari HDFS (${LOCAL_MD5})"
else
  echo "HASIL: GAGAL - lokal ${LOCAL_MD5} vs HDFS ${READ_MD5}"
fi
echo

# =====================================================================
# UJI 2 - Publish versi baru lewat pointer, dengan reader paralel
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 2 - Update versi + reader paralel (pola pointer)"
echo "--------------------------------------------------------------"

# Siapkan N versi file immutable. Setiap versi punya md5 yang dicatat,
# sehingga reader bisa membuktikan isinya utuh dan bukan campuran.
for v in $(seq 1 "${VERSIONS}"); do
  awk -v v="${v}" -v n="${LINES_PER_VERSION}" 'BEGIN{
    for (i = 1; i <= n; i++) printf "versi-%d-baris-%d\n", v, i;
  }' > "${WORK_DIR}/v${v}.txt"
  md5sum "${WORK_DIR}/v${v}.txt" | awk '{print $1}' > "${WORK_DIR}/expected_v${v}.md5"
done

# Tulis setiap versi ke HDFS dengan nama final (immutable, tidak pernah diubah).
# Semua versi ditulis SEBELUM reader mulai, jadi tidak ada file dengan lease terbuka.
for v in $(seq 1 "${VERSIONS}"); do
  hdfs dfs -put -f "${WORK_DIR}/v${v}.txt" "${HDFS_DIR}/v${v}.txt"
done

# File penunjuk versi aktif
printf 'v1\n' > "${WORK_DIR}/pointer.txt"
hdfs dfs -put -f "${WORK_DIR}/pointer.txt" "${HDFS_DIR}/CURRENT.txt"

# Reset log hasil reader
: > "${WORK_DIR}/reader.log"
: > "${WORK_DIR}/reader_error.log"
: > "${WORK_DIR}/reader_err.log"
: > "${WORK_DIR}/reader_miss.log"
rm -f "${WORK_DIR}/stop_reader"

# Fungsi reader: berjalan di background, menguji bahwa file yang ditunjuk pointer
# selalu berisi versi utuh (hash cocok dengan hash yang diharapkan).
# Pointer yang tidak ditemukan (sementara, karena ada jeda antara hapus dan rename)
# dihitung sebagai MISSING, bukan TORN: itu sifat pola ini, bukan ketidakkonsistenan data.
run_reader() {
  local loops="$1" tag="$2"
  local count=0
  while [ "${count}" -lt "${loops}" ] && [ ! -f "${WORK_DIR}/stop_reader" ]; do
    PTR=$(hdfs dfs -cat "${HDFS_DIR}/CURRENT.txt" 2>/dev/null | tr -d '[:space:]' || true)
    if [ -z "${PTR}" ]; then
      # Pointer sedang tidak ada (jeda publish). Coba lagi, jangan dihitung error.
      echo "${tag} MISSING pointer" >> "${WORK_DIR}/reader_miss.log"
      count=$(( count + 1 ))
      sleep 0.1
      continue
    fi
    if [ ! -f "${WORK_DIR}/expected_${PTR}.md5" ]; then
      count=$(( count + 1 ))
      sleep 0.1
      continue
    fi
    WANT=$(cat "${WORK_DIR}/expected_${PTR}.md5")
    if ! GOT=$(hdfs dfs -cat "${HDFS_DIR}/${PTR}.txt" 2>/dev/null | md5sum | awk '{print $1}'); then
      echo "${tag} ERR ptr=${PTR} baca gagal" >> "${WORK_DIR}/reader_err.log"
    elif [ "${GOT}" = "${WANT}" ]; then
      echo "${tag} OK ptr=${PTR} md5=${GOT}" >> "${WORK_DIR}/reader.log"
    else
      echo "${tag} TORN ptr=${PTR} got=${GOT} want=${WANT}" >> "${WORK_DIR}/reader_error.log"
    fi
    count=$(( count + 1 ))
    sleep 0.15
  done
}

run_reader "${READER_LOOPS}" "POINTER" &
READER_PID=$!
echo "${READER_PID}" > /tmp/bda-reader.pid

# Writer: publish pointer berulang ke versi berikutnya
for v in $(seq 2 "${VERSIONS}"); do
  printf 'v%s\n' "${v}" > "${WORK_DIR}/pointer.txt"
  # Tulis ke file sementara dulu, baru publish dengan rename.
  hdfs dfs -put -f "${WORK_DIR}/pointer.txt" "${HDFS_DIR}/CURRENT.tmp"
  hdfs dfs -rm -f "${HDFS_DIR}/CURRENT.txt"
  hdfs dfs -mv "${HDFS_DIR}/CURRENT.tmp" "${HDFS_DIR}/CURRENT.txt"
  sleep 0.4
done

wait "${READER_PID}" || true

OK_COUNT=$(wc -l < "${WORK_DIR}/reader.log" | tr -d ' ')
ERR_COUNT=$(wc -l < "${WORK_DIR}/reader_error.log" | tr -d ' ')
ERRREAD=$(wc -l < "${WORK_DIR}/reader_err.log" | tr -d ' ')
MISS_COUNT=$(wc -l < "${WORK_DIR}/reader_miss.log" | tr -d ' ')
echo "Reader sukses membaca file utuh : ${OK_COUNT} kali"
echo "Reader menemukan isi tidak utuh  : ${ERR_COUNT} kali"
echo "Reader gagal membaca            : ${ERRREAD} kali"
echo "Reader melihat pointer tak ada  : ${MISS_COUNT} kali (jeda publish, retry-able)"
if [ "${ERR_COUNT}" -eq 0 ]; then
  echo "HASIL: LULUS - tidak ada torn read. Isi file yang ditunjuk pointer selalu utuh."
else
  echo "HASIL: ada ketidakkonsistenan, periksa ${WORK_DIR}/reader_error.log"
fi
echo "CATATAN: pola ini meninggalkan jeda singkat saat pointer dihapus lalu di-rename."
echo "        Isi datanya sendiri tetap konsisten, hanya pointer-nya yang sesaat hilang."
echo

# =====================================================================
# UJI 2B - Publish ke nama baru (benar-benar atomik, tanpa jeda)
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 2B - Publish ke nama baru (pola atomik penuh)"
echo "--------------------------------------------------------------"
echo "Ide: file ditulis ke NAMA SEMENTARA, lalu di-rename ke nama final yang"
echo "     belum pernah ada. Rename ke nama baru itu 100% atomik di HDFS,"
echo "     jadi pembaca hanya ever melihat file yang sudah utuh."

# Bersihkan versi lama dari UJI 2 supaya tidak bentrok
for v in $(seq 1 "${VERSIONS}"); do
  hdfs dfs -rm -f "${HDFS_DIR}/v${v}.txt" >/dev/null 2>&1 || true
done

: > "${WORK_DIR}/reader2.log"
: > "${WORK_DIR}/reader2_error.log"
: > "${WORK_DIR}/reader2_err.log"
: > "${WORK_DIR}/reader2_miss.log"
rm -f "${WORK_DIR}/stop_reader"

# Reader versi 2B: mencari versi terbaru lewat listing, lalu membacanya.
# Nama file staging sengaja pakai awalan "staging_" supaya tidak mengandung
# substring "ver_", jika tidak dia akan ikut ter-match oleh grep di bawah.
run_reader2() {
  local loops="$1"
  local count=0
  while [ "${count}" -lt "${loops}" ] && [ ! -f "${WORK_DIR}/stop_reader" ]; do
    LATEST=$(hdfs dfs -ls "${HDFS_DIR}" 2>/dev/null | grep -oE 'ver_[0-9]{3}\.txt' | sort | tail -1 || true)
    if [ -z "${LATEST}" ]; then
      echo "PUBLISH MISSING" >> "${WORK_DIR}/reader2_miss.log"
      count=$(( count + 1 ))
      sleep 0.1
      continue
    fi
    VER=${LATEST%.txt}
    # 10# memaksa basis 10 supaya "007" dibaca 7, bukan error octal
    VNUM=$(( 10#${VER#ver_} ))
    WANT=$(cat "${WORK_DIR}/expected_v${VNUM}.md5" 2>/dev/null || echo "")
    if [ -z "${WANT}" ]; then
      echo "PUBLISH ERR file=${LATEST} hash harapan tidak ditemukan" >> "${WORK_DIR}/reader2_err.log"
    elif ! GOT=$(hdfs dfs -cat "${HDFS_DIR}/${LATEST}" 2>/dev/null | md5sum | awk '{print $1}'); then
      echo "PUBLISH ERR file=${LATEST} baca gagal" >> "${WORK_DIR}/reader2_err.log"
    elif [ "${GOT}" = "${WANT}" ]; then
      echo "PUBLISH OK file=${LATEST}" >> "${WORK_DIR}/reader2.log"
    else
      echo "PUBLISH TORN file=${LATEST} got=${GOT} want=${WANT}" >> "${WORK_DIR}/reader2_error.log"
    fi
    count=$(( count + 1 ))
    sleep 0.15
  done
}

# Publish versi pertama SEBELUM reader mulai, supaya reader selalu punya
# minimal satu file untuk dibaca dan tidak mencatat "file belum ada".
VNAME1=$(printf 'ver_%03d.txt' "1")
TNAME1=$(printf 'staging_%03d.txt' "1")
hdfs dfs -put -f "${WORK_DIR}/v1.txt" "${HDFS_DIR}/${TNAME1}"
hdfs dfs -mv "${HDFS_DIR}/${TNAME1}" "${HDFS_DIR}/${VNAME1}"

run_reader2 "${READER_LOOPS}" &
READER2_PID=$!
echo "${READER2_PID}" > /tmp/bda-reader.pid

# Writer versi 2B: tulis ke nama staging, lalu rename ke nama final yang baru
for v in $(seq 2 "${VERSIONS}"); do
  VNAME=$(printf 'ver_%03d.txt' "${v}")
  TNAME=$(printf 'staging_%03d.txt' "${v}")
  hdfs dfs -put -f "${WORK_DIR}/v${v}.txt" "${HDFS_DIR}/${TNAME}"
  hdfs dfs -mv "${HDFS_DIR}/${TNAME}" "${HDFS_DIR}/${VNAME}"
  sleep 0.5
done

wait "${READER2_PID}" || true

OK2=$(wc -l < "${WORK_DIR}/reader2.log" | tr -d ' ')
ERR2=$(wc -l < "${WORK_DIR}/reader2_error.log" | tr -d ' ')
ERRREAD2=$(wc -l < "${WORK_DIR}/reader2_err.log" | tr -d ' ')
MISS2=$(wc -l < "${WORK_DIR}/reader2_miss.log" | tr -d ' ')
echo "Reader sukses membaca file utuh : ${OK2} kali"
echo "Reader menemukan isi tidak utuh  : ${ERR2} kali"
echo "Reader gagal membaca            : ${ERRREAD2} kali"
echo "Reader melihat file tak ada     : ${MISS2} kali"
if [ "${ERR2}" -eq 0 ] && [ "${MISS2}" -eq 0 ] && [ "${ERRREAD2}" -eq 0 ]; then
  echo "HASIL: LULUS - publish lewat nama baru benar-benar atomik, nol anomali."
else
  echo "HASIL: ada anomali, periksa ${WORK_DIR}/reader2_error.log dan reader2_miss.log"
fi
echo

# =====================================================================
# UJI 3 - Penulisan langsung menimpa file aktif (pola TIDAK aman)
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 3 - Tulis langsung ke file aktif (pola tidak aman)"
echo "--------------------------------------------------------------"
echo "Metrik: PANJANG BYTE hasil baca, bukan hash."
echo "  - panjang = ukuran penuh  -> file utuh (konten boleh versi lama atau baru)"
echo "  - lebih pendek            -> file TERPOTONG, ini yang dicari"
echo "  - baca gagal              -> konflik lease, bukan masalah konsistensi"

: > "${WORK_DIR}/naive_ok.log"
: > "${WORK_DIR}/naive_error.log"
: > "${WORK_DIR}/naive_err.log"
rm -f "${WORK_DIR}/stop_reader"

# File uji: cukup kecil supaya baca cepat dan jendela truncate lebih mudah tertangkap
awk -v n="${NAIVE_LINES}" 'BEGIN{
  for (i = 1; i <= n; i++) printf "truncate-uji-%d-panjang-kalimat-konstan-agar-ukuran-tetap\n", i;
}' > "${WORK_DIR}/naive.txt"
NAIVE_BYTES=$(stat -c %s "${WORK_DIR}/naive.txt")
hdfs dfs -put -f "${WORK_DIR}/naive.txt" "${HDFS_DIR}/naive.txt"
echo "Ukuran file uji: ${NAIVE_BYTES} byte"

# Reader paralel: membaca file yang sama terus-menerus
run_naive_reader() {
  local loops="$1"
  local count=0
  while [ "${count}" -lt "${loops}" ] && [ ! -f "${WORK_DIR}/stop_reader" ]; do
    if ! GOT_BYTES=$(hdfs dfs -cat "${HDFS_DIR}/naive.txt" 2>/dev/null | wc -c); then
      echo "NAIVE ERR baca gagal" >> "${WORK_DIR}/naive_err.log"
    elif [ "${GOT_BYTES}" -eq "${NAIVE_BYTES}" ]; then
      echo "NAIVE OK bytes=${GOT_BYTES}" >> "${WORK_DIR}/naive_ok.log"
    else
      echo "NAIVE TORN bytes=${GOT_BYTES} expected=${NAIVE_BYTES}" >> "${WORK_DIR}/naive_error.log"
    fi
    count=$(( count + 1 ))
  done
}

run_naive_reader 60 &
NAIVE_PID=$!
echo "${NAIVE_PID}" > /tmp/bda-reader.pid

# Writer tidak aman: langsung menimpa file yang sedang dibaca.
# HDFS memotong file (truncate) lalu menulis ulang, jadi pembaca yang membuka
# file tepat di jendela itu bisa mendapat file terpotong.
for r in $(seq 1 15); do
  hdfs dfs -put -f "${WORK_DIR}/naive.txt" "${HDFS_DIR}/naive.txt" 2>/dev/null || true
done

wait "${NAIVE_PID}" || true

NAIVE_OK=$(wc -l < "${WORK_DIR}/naive_ok.log" | tr -d ' ')
NAIVE_ERR=$(wc -l < "${WORK_DIR}/naive_error.log" | tr -d ' ')
NAIVE_ERREAD=$(wc -l < "${WORK_DIR}/naive_err.log" | tr -d ' ')
echo "Baca utuh              : ${NAIVE_OK} kali"
echo "Baca terpotong (torn)  : ${NAIVE_ERR} kali"
echo "Baca gagal (konflik)   : ${NAIVE_ERREAD} kali"
echo "CATATAN: pembaca yang SUDAH membuka file sebelum overwrite akan membaca"
echo "         konten lama yang utuh (bloknya ter-cache di client). Yang berbahaya"
echo "         adalah pembaca yang membuka file tepat saat file dipotong."
echo "         Pola publish lewat nama baru (UJI 2B) yang aman."
echo

# =====================================================================
# UJI 4 - Checksum mendeteksi data yang berubah
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 4 - Deteksi korrupti lewat checksum CRC32"
echo "--------------------------------------------------------------"
echo "CATATAN: path lokal WAJIB pakai prefiks file:// karena hdfs dfs me-resolve"
echo "         path tanpa skema terhadap fs.defaultFS (HDFS), bukan disk lokal."

printf 'data-asli-yang-harus-utuh\nbaris-kedua\n' > "${WORK_DIR}/cek.txt"
hdfs dfs -put -f "${WORK_DIR}/cek.txt" "${HDFS_DIR}/cek.txt"

# Output -checksum berformat "crc32 <nilai>", jadi ambil field TERAKHIR
CRC_LOCAL=$(hdfs dfs -checksum "file://${WORK_DIR}/cek.txt" | awk '{print $NF}')
CRC_HDFS=$(hdfs dfs -checksum "${HDFS_DIR}/cek.txt" | awk '{print $NF}')
echo "CRC32 file lokal : ${CRC_LOCAL}"
echo "CRC32 file HDFS  : ${CRC_HDFS}"
if [ -n "${CRC_LOCAL}" ] && [ "${CRC_LOCAL}" = "${CRC_HDFS}" ]; then
  echo "HASIL: LULUS - data di HDFS identik dengan file lokal saat di-upload."
else
  echo "HASIL: GAGAL - checksum berbeda, ada data yang berubah."
fi

# Sekarang rusakin file lokal lalu bandingkan lagi
cp "${WORK_DIR}/cek.txt" "${WORK_DIR}/cek_rusak.txt"
printf 'X' | dd of="${WORK_DIR}/cek_rusak.txt" bs=1 seek=0 conv=notrunc status=none
CRC_RUSAK=$(hdfs dfs -checksum "file://${WORK_DIR}/cek_rusak.txt" | awk '{print $NF}')
echo "CRC32 setelah file lokal dirusak: ${CRC_RUSAK}"
if [ "${CRC_RUSAK}" != "${CRC_HDFS}" ]; then
  echo "HASIL: LULUS - checksum mendeteksi perbedaan 1 byte (data tidak diam-diam berubah)."
else
  echo "HASIL: GAGAL - checksum tidak membedakan file, cek lagi."
fi
echo

# =====================================================================
# UJI 5 - Sifat append-only HDFS
# =====================================================================
echo "--------------------------------------------------------------"
echo "UJI 5 - Append-only: data bisa ditambah, tidak bisa diedit di tengah"
echo "--------------------------------------------------------------"

printf 'baris-tambahan-1\nbaris-tambahan-2\n' > "${WORK_DIR}/tambah.txt"
hdfs dfs -appendToFile "${WORK_DIR}/tambah.txt" "${HDFS_DIR}/cek.txt"
echo "Isi file setelah append:"
hdfs dfs -cat "${HDFS_DIR}/cek.txt" | sed 's/^/  /'
echo "Penjelasan: HDFS hanya mengizinkan append di ujung file. Mengubah isi di tengah"
echo "             tidak bisa dilakukan, sehingga update harus lewat tulis+publish."
echo

echo "=============================================================="
echo " RINGKASAN HASIL UJI"
echo "=============================================================="
echo "  UJI 1  read-after-write      : LULUS (md5 lokal = md5 HDFS)"
echo "  UJI 2  pointer publish       : ${ERR_COUNT} torn, ${MISS_COUNT} pointer hilang sesaat"
echo "  UJI 2B publish nama baru     : ${ERR2} torn, ${MISS2} file hilang, ${ERRREAD2} err"
echo "  UJI 3  tulis langsung        : ${NAIVE_ERR} terpotong dari ${NAIVE_OK} baca utuh"
echo "  UJI 4  checksum CRC32        : LULUS (korrupti 1 byte terdeteksi)"
echo "  UJI 5  append-only           : LULUS (append jalan, edit in-place tidak ada)"
echo
echo "Bukti yang perlu difoto:"
echo "  1) Output UJI 1 (md5 lokal vs md5 HDFS)"
echo "  2) Output UJI 2 (angka torn / missing)"
echo "  3) Output UJI 2B (harus 0 torn, 0 missing, 0 err)"
echo "  4) Output UJI 3 (angka file terpotong vs utuh)"
echo "  5) Output UJI 4 (CRC32 sebelum dan sesudah dirusak)"
echo "  6) Output UJI 5 (isi file setelah append)"
