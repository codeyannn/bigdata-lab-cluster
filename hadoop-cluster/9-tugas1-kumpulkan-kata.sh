#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 1: Kumpulkan file .txt berisi kata (total >= 10 GiB) ke HDFS
# Jalankan di PC WORKER (bukan master). Worker sudah punya client HDFS, sehingga file
# yang di-upload akan disebar NameNode ke 17 DataNode secara otomatis.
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

HDFS_DIR="${HDFS_DIR:-/praktikum/kata}"       # Direktori tujuan di HDFS
WORK_DIR="${WORK_DIR:-$HOME/kata-temp}"       # Staging area di disk lokal worker
TARGET_BYTES="${TARGET_BYTES:-10737418240}"   # 10 GiB dalam byte
LINES_PER_FILE="${LINES_PER_FILE:-9000000}"   # Jumlah baris kata per file .txt
EST_BYTES_PER_LINE=23                         # Estimasi panjang satu baris (dihitung dari uji: 22 byte + margin)

# --- Cek prasyarat: client HDFS harus bisa contacted dengan NameNode ---
if ! hdfs dfs -ls / >/dev/null 2>&1; then
  echo "[ERROR] Worker tidak bisa menghubungi NameNode via HDFS." >&2
  echo "        Pastikan: 1) cluster menyala, 2) core-site.xml worker menunjuk master," >&2
  echo "        3) variabel HADOOP_HOME dan JAVA_HOME benar." >&2
  exit 1
fi

# Hitung jumlah file yang dibutuhkan agar total ukuran mencapai target
EST_BYTES_PER_FILE=$(( LINES_PER_FILE * EST_BYTES_PER_LINE ))
FILE_COUNT=$(( (TARGET_BYTES + EST_BYTES_PER_FILE - 1) / EST_BYTES_PER_FILE ))

echo "=== Tugas 1: Kumpulkan file .txt kata ke HDFS ==="
echo "Target directory   : ${HDFS_DIR}"
echo "Target ukuran      : $(( TARGET_BYTES / 1024 / 1024 / 1024 )) GiB"
echo "Jumlah file planned : ${FILE_COUNT} file x ${LINES_PER_FILE} baris"
echo "Staging lokal      : ${WORK_DIR}"
echo

# Pastikan direktori HDFS dan staging lokal siap
hdfs dfs -mkdir -p "${HDFS_DIR}"
mkdir -p "${WORK_DIR}"

# Fungsi: generate satu file .txt berisi kata menggunakan awk (satu proses, jauh lebih
# cepat daripada echo/loop shell untuk puluhan juta baris)
generate_words_file() {
  local out="$1" lines="$2"
  awk -v n="$lines" 'BEGIN{
    split("data hadoop spark hdfs mapreduce namenode datanode replication node cluster word text", W, " ");
    m = 12;
    for (i = 1; i <= n; i++) {
      w1 = W[(i % m) + 1];
      w2 = W[(i % 7) + 2];
      printf "%s-%d-%s\n", w1, i, w2;
    }
  }' > "$out"
}

TOTAL_UPLOADED=0
for i in $(seq 1 "${FILE_COUNT}"); do
  NAME="$(printf 'kata_%03d.txt' "${i}")"
  LOCAL="${WORK_DIR}/${NAME}"
  REMOTE="${HDFS_DIR}/${NAME}"

  # Kalau file sudah ada di HDFS, lewati generate+upload (bikin script bisa di-resume)
  if hdfs dfs -stat '%s' "${REMOTE}" >/dev/null 2>&1; then
    echo "[${i}/${FILE_COUNT}] ${NAME} sudah ada di HDFS, dilewati."
    continue
  fi

  echo "[${i}/${FILE_COUNT}] Generate ${LINES_PER_FILE} baris -> ${LOCAL} ..."
  generate_words_file "${LOCAL}" "${LINES_PER_FILE}"

  LOCAL_SIZE=$(stat -c %s "${LOCAL}")
  echo "[${i}/${FILE_COUNT}] Upload ke HDFS (${LOCAL_SIZE} byte) ..."
  hdfs dfs -put -f "${LOCAL}" "${REMOTE}"

  # Hapus file lokal setelah upload supaya kuota disk worker tidak habis
  rm -f "${LOCAL}"
  TOTAL_UPLOADED=$(( TOTAL_UPLOADED + LOCAL_SIZE ))
  printf "[%d/%d] Selesai. Akumulasi upload: %s\n" "${i}" "${FILE_COUNT}" \
    "$(numfmt --to=iec --suffix=B "${TOTAL_UPLOADED}" 2>/dev/null || echo "${TOTAL_UPLOADED} B")"
done

# --- Top-up: pastikan total ukuran benar-benar mencapai target ---
# Estimasi jumlah file dihitung dari asumsi panjang baris, jadi bisa meleset.
# Di sini ukuran riil diukur ulang dari HDFS dan dilengkapi bila masih kurang.
hdfs_total_bytes() {
  hdfs dfs -du -s "${HDFS_DIR}" 2>/dev/null | awk 'NR==1 {print $1}'
}

EXTRA=0
while true; do
  CURRENT_TOTAL=$(hdfs_total_bytes || echo 0)
  CURRENT_TOTAL=${CURRENT_TOTAL:-0}
  if [ "${CURRENT_TOTAL}" -ge "${TARGET_BYTES}" ]; then
    break
  fi
  if [ "${EXTRA}" -ge 20 ]; then
    echo "[PERINGATAN] Tetap kurang dari target setelah 20 file tambahan." >&2
    break
  fi
  EXTRA=$(( EXTRA + 1 ))
  IDX=$(( FILE_COUNT + EXTRA ))
  NAME="$(printf 'kata_%03d.txt' "${IDX}")"
  LOCAL="${WORK_DIR}/${NAME}"
  REMOTE="${HDFS_DIR}/${NAME}"
  if hdfs dfs -stat '%s' "${REMOTE}" >/dev/null 2>&1; then
    continue
  fi
  echo "[top-up] Total ${CURRENT_TOTAL} byte < target ${TARGET_BYTES}. Menambah ${NAME} ..."
  generate_words_file "${LOCAL}" "${LINES_PER_FILE}"
  hdfs dfs -put -f "${LOCAL}" "${REMOTE}"
  rm -f "${LOCAL}"
done
echo "[top-up] Total ukuran di HDFS sekarang ${CURRENT_TOTAL} byte."

# --- Verifikasi 1: total ukuran di HDFS ---
echo
echo "=== Verifikasi: total ukuran di HDFS ==="
hdfs dfs -du -s -h "${HDFS_DIR}"

# --- Verifikasi 2: berapa DataNode yang benar-benar menyimpan blok file ini ---
echo
echo "=== Verifikasi: sebaran blok antar DataNode ==="
hdfs fsck "${HDFS_DIR}" -files -blocks -locations 2>/dev/null \
  | grep -oE '192\.168\.110\.[0-9]+' \
  | sort -u > "${WORK_DIR}/datanode-list.txt" || true

NODE_COUNT=$(wc -l < "${WORK_DIR}/datanode-list.txt" | tr -d ' ')
echo "Jumlah DataNode different yang holding blok: ${NODE_COUNT} dari 17 worker"
echo "Daftar IP:"
sed 's/^/  - /' "${WORK_DIR}/datanode-list.txt"

# --- Verifikasi 2b: kualitas replikasi (penting untuk didokumentasikan) ---
echo
echo "=== Verifikasi: status replikasi ==="
hdfs fsck "${HDFS_DIR}" -files -blocks 2>/dev/null \
  | grep -E 'Status:|Total blocks|Minimally replicated|Under-replicated|Over-replicated|Missing blocks|Corrupt blocks|Default replication|Average block replication' \
  | sed 's/^/  /' || true

echo
echo "=== Verifikasi: jumlah file dan blok per file ==="
echo "  jumlah file .txt : $(hdfs dfs -ls "${HDFS_DIR}" | grep -c '\.txt$' || true)"
hdfs fsck "${HDFS_DIR}" -files -blocks 2>/dev/null | grep "Total blocks" | sed 's/^/  /'

# --- Verifikasi 3: sample isi file ---
echo
echo "=== Sample isi file (5 baris pertama) ==="
hdfs dfs -cat "${HDFS_DIR}/kata_001.txt" 2>/dev/null | head -5

echo
echo "=== Selesai. Step ini sekarang bisa didokumentasikan dengan screenshot ==="
echo "Bukti yang perlu difoto:"
echo "  1) Output 'hdfs dfs -du -s -h ${HDFS_DIR}'"
echo "  2) Output sebaran DataNode (${NODE_COUNT} IP)"
echo "  3) Terminal saat upload file (menampilkan progress blok)"
