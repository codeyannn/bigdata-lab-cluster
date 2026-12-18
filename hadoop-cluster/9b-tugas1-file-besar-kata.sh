#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 11 (Varian B): satu file .txt besar berisi kata, minimal 10 GiB
# Jalankan di PC WORKER.
#
# Kenapa file di-stream langsung ke HDFS?
#   File 10 GiB tidak muat di /tmp worker (mengalami "Disk quota exceeded" di sesi lalu).
#   Dengan pipe "awk | hdfs dfs -put -", data mengalir langsung dari generator ke DataNode
#   tanpa pernah disimpan penuh di disk lokal. Teknik ini sama dengan yang dipakai di
#   Tugas 9 (dd if=/dev/zero | hdfs dfs -put -).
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

HDFS_PATH="${HDFS_PATH:-/praktikum/kata/big_10gb_kata.txt}"  # File tujuan di HDFS
TARGET_BYTES="${TARGET_BYTES:-10737418240}"                  # 10 GiB dalam byte
CHUNK_LINES="${CHUNK_LINES:-50000000}"                       # Baris per potongan upload
BYTES_PER_LINE=29                                            # Panjang baris hasil generator (terukur: 29 byte)
TOTAL_LINES=$(( (TARGET_BYTES / BYTES_PER_LINE) + 1000000 ))  # Sedikit lebih dari target

if ! hdfs dfs -ls / >/dev/null 2>&1; then
  echo "[ERROR] Worker tidak bisa menghubungi NameNode via HDFS." >&2
  exit 1
fi

echo "=============================================================="
echo " TUGAS 11 VARIAN B - Satu file .txt kata minimal 10 GiB"
echo "=============================================================="
echo "File tujuan   : ${HDFS_PATH}"
echo "Target ukuran : $(( TARGET_BYTES / 1024 / 1024 / 1024 )) GiB"
echo "Total baris   : ${TOTAL_LINES} (${CHUNK_LINES} per potongan)"
echo

# Direktori tujuan harus ada
hdfs dfs -mkdir -p "$(dirname "${HDFS_PATH}")"

# Fungsi: generator kata. Satu proses awk, jauh lebih cepat daripada loop shell
# untuk ratusan juta baris.
generate_words() {
  local lines="$1" offset="$2"
  awk -v n="${lines}" -v off="${offset}" 'BEGIN{
    split("data hadoop spark hdfs mapreduce namenode datanode replication node cluster word text analyze cluster batch stream", W, " ");
    m = 16;
    for (i = 1; i <= n; i++) {
      w1 = W[(i % m) + 1];
      w2 = W[(i % 11) + 2];
      w3 = W[(i % 5) + 3];
      printf "%s-%d-%s-%s\n", w1, i + off, w2, w3;
    }
  }'
}

# Kalau file sudah ada, hapus dulu supaya mulai bersih (bisa diulang)
if hdfs dfs -stat '%s' "${HDFS_PATH}" >/dev/null 2>&1; then
  echo "[info] File sudah ada, dihapus dulu untuk mulai bersih ..."
  hdfs dfs -rm -f "${HDFS_PATH}"
fi

# Upload per potongan. Potongan pertama pakai put (membuat file),
# berikutnya pakai appendToFile (menambah di ujung, sifat HDFS append-only).
OFFSET=0
CHUNK=1
TOTAL_CHUNKS=$(( (TOTAL_LINES + CHUNK_LINES - 1) / CHUNK_LINES ))

while [ "${OFFSET}" -lt "${TOTAL_LINES}" ]; do
  # Potongan terakhir hanya dibuat sebesar sisa baris, jangan lebih
  REMAINING=$(( TOTAL_LINES - OFFSET ))
  THIS_CHUNK=${CHUNK_LINES}
  if [ "${REMAINING}" -lt "${CHUNK_LINES}" ]; then
    THIS_CHUNK=${REMAINING}
  fi

  echo "[${CHUNK}/${TOTAL_CHUNKS}] Stream ${THIS_CHUNK} baris dari offset ${OFFSET} ..."

  if [ "${CHUNK}" -eq 1 ]; then
    generate_words "${THIS_CHUNK}" "${OFFSET}" | hdfs dfs -put - "${HDFS_PATH}"
  else
    generate_words "${THIS_CHUNK}" "${OFFSET}" | hdfs dfs -appendToFile - "${HDFS_PATH}"
  fi

  OFFSET=$(( OFFSET + THIS_CHUNK ))
  CHUNK=$(( CHUNK + 1 ))

  # Tampilkan ukuran file di HDFS sekarang
  SIZE=$(hdfs dfs -stat '%s' "${HDFS_PATH}" 2>/dev/null || echo 0)
  PCT=$(( SIZE * 100 / TARGET_BYTES ))
  echo "        ukuran sekarang: ${SIZE} byte (${PCT}% dari target)"
done

echo
echo "=== Verifikasi ==="
hdfs dfs -ls -h "$(dirname "${HDFS_PATH}")"

echo
echo "Ukuran file : $(hdfs dfs -stat '%s' "${HDFS_PATH}") byte"
echo "Jumlah baris: $(hdfs dfs -cat "${HDFS_PATH}" | wc -l)"

echo
echo "Sample 5 baris pertama:"
hdfs dfs -cat "${HDFS_PATH}" | head -5

echo
echo "Sample 5 baris terakhir:"
hdfs dfs -cat "${HDFS_PATH}" | tail -5

echo
echo "=== Status blok dan replikasi ==="
hdfs fsck "${HDFS_PATH}" -files -blocks 2>/dev/null \
  | grep -E 'Status:|Total blocks|Minimally replicated|Under-replicated|Over-replicated|Missing blocks|Corrupt blocks|Default replication|Average block replication' \
  | sed 's/^/  /' || true

echo
echo "=== Lokasi blok (pembuktian blok tersebar ke banyak DataNode) ==="
hdfs fsck "${HDFS_PATH}" -files -blocks -locations 2>/dev/null \
  | grep -oE '192\.168\.110\.[0-9]+' \
  | sort | uniq -c | sort -rn | sed 's/^/  /' || true

echo
echo "=== SELESAI ==="
echo "Bukti yang perlu difoto:"
echo "  1) Output 'hdfs dfs -ls -h' + ukuran file (harus >= 10 GiB)"
echo "  2) Jumlah baris (harus sekitar ${TOTAL_LINES})"
echo "  3) Sample isi file (awal dan akhir)"
echo "  4) Status blok: Average block replication harus 3.0"
echo "  5) Daftar DataNode penyimpan blok (menunjukkan blok tersebar)"
