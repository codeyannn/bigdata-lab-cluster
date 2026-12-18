#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 4b: Verifikasi YARN Log Aggregation dari WORKER
#
# Jalankan di PC WORKER (bukan master). Script ini membuktikan bahwa log job
# YARN yang tadinya tercecer di disk lokal NodeManager sekarang bisa diakses
# dari HDFS untuk semua user, itulah gunanya log aggregation.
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

HDFS_IN="/uji-log/input"          # Folder input untuk job contoh
HDFS_OUT="/uji-log/output"        # Folder output job contoh
LOG_ROOT="/tmp/logs"              # Root log aggregation di HDFS
NM_LOG_DIR="/opt/hadoop/logs/container" # Folder log container lokal di worker ini

remote_master_check() {
  # BatchMode=yes supaya tidak pernah menggantung menunggu input password.
  # Worker memang tidak punya key ke master, jadi cek ini bersifat opsional.
  ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 \
    bigdata2026@192.168.110.201 \
    "grep -A1 'yarn.log-aggregation.enable' /opt/hadoop/etc/hadoop/yarn-site.xml | grep -oE 'true|false' | head -1" 2>/dev/null \
    || echo "tidak-bisa-cek (worker tidak punya akses SSH ke master)"
}

echo "=============================================================="
echo " VERIFIKASI YARN LOG AGGREGATION DARI WORKER"
echo "=============================================================="

# --- Cek 1: apakah agregasi sudah nyala di master ---
echo "[1] Status property di master: $(remote_master_check)"

# --- Cek 2: jumlah NodeManager yang RUNNING ---
echo "[2] NodeManager aktif:"
yarn node -list 2>/dev/null | sed 's/^/    /' || echo "    (gagal membaca daftar node, cek ResourceManager)"

# --- Cek 3: siapkan input job ---
echo "[3] Menyiapkan data input untuk job contoh ..."
hdfs dfs -rm -r -f "${HDFS_IN}" >/dev/null 2>&1 || true
hdfs dfs -rm -r -f "${HDFS_OUT}" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p "${HDFS_IN}"
printf 'bigdata hadoop hdfs\nhadoop hdfs bigdata\nspark hadoop bigdata\n' | hdfs dfs -put - "${HDFS_IN}/kata.txt"
hdfs dfs -ls "${HDFS_IN}" | sed 's/^/    /'

# --- Cek 4: jalankan job contoh ---
# Job contoh memakai MapReduce examples. Kalau jar-nya tidak ada di cluster,
# script tetap jalan sampai tahap aggregated log, dan memberi petunjuk langkah manual.
EXAMPLES_JAR=$(ls -1 "${HADOOP_HOME}"/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar 2>/dev/null | head -1 || true)

if [ -n "${EXAMPLES_JAR}" ]; then
  echo "[4] Menjalankan job MapReduce wordcount (${EXAMPLES_JAR}) ..."
  hadoop jar "${EXAMPLES_JAR}" wordcount "${HDFS_IN}" "${HDFS_OUT}" >/dev/null 2>&1 || true
  echo "    Output job:"
  hdfs dfs -cat "${HDFS_OUT}/part-r-00000" 2>/dev/null | sed 's/^/      /' || echo "      (output belum ada, cek log di bawah)"
else
  echo "[4] Jar hadoop-mapreduce-examples tidak ditemukan di cluster."
  echo "    Lewati job MapReduce, tapi tetap bisa upload file contoh."
fi

# --- Cek 5: log container lokal di worker ini (SEBELUM diagregasi) ---
echo "[5] Log container lokal di worker ini (${NM_LOG_DIR}):"
if [ -d "${NM_LOG_DIR}" ]; then
  echo "    isi folder (${NM_LOG_DIR}):"
  ls -1 "${NM_LOG_DIR}" 2>/dev/null | head -10 | sed 's/^/      /'
  LOCAL_COUNT=$(find "${NM_LOG_DIR}" -maxdepth 2 -type f 2>/dev/null | wc -l | tr -d ' ')
  echo "    jumlah file log lokal: ${LOCAL_COUNT}"
else
  echo "    folder belum ada (belum ada job yang jalan di worker ini)"
fi

# --- Cek 6: hasil log aggregation di HDFS ---
echo "[6] Log yang sudah diagregasi di HDFS (${LOG_ROOT}/$(whoami)/):"
if hdfs dfs -ls "${LOG_ROOT}/$(whoami)/logs" >/dev/null 2>&1; then
  hdfs dfs -ls -R "${LOG_ROOT}/$(whoami)/logs" 2>/dev/null | head -30 | sed 's/^/    /'
  APP_COUNT=$(hdfs dfs -ls "${LOG_ROOT}/$(whoami)/logs" 2>/dev/null | grep -c 'application_' || true)
  echo "    jumlah aplikasi yang log-nya terkumpul: ${APP_COUNT}"
  echo
  echo "    Contoh isi stdout container:"
  FIRST_LOG=$(hdfs dfs -ls -R "${LOG_ROOT}/$(whoami)/logs" 2>/dev/null | grep -E '\.log$|\.stdout$' | head -1 | awk '{print $NF}')
  if [ -n "${FIRST_LOG}" ]; then
    echo "    file: ${FIRST_LOG}"
    hdfs dfs -cat "${FIRST_LOG}" 2>/dev/null | head -15 | sed 's/^/      /'
  fi
else
  echo "    (belum ada log terkumpul - normal kalau belum ada job yang selesai diaggregasi)"
  echo "    Tunggu 1-2 menit setelah job selesai, lalu jalankan script ini lagi."
fi

echo
echo "=== RINGKASAN ==="
echo "Sebelum log aggregation : log container tercecer di 17 PC NodeManager"
echo "Setelah log aggregation  : log container terkumpul di HDFS ${LOG_ROOT}/<user>/logs/"
echo "Artinya                 : satu basis log yang bisa diakses semua user"
echo
echo "Bukti yang perlu difoto:"
echo "  1) yarn node -list (17 NodeManager RUNNING)"
echo "  2) Output job wordcount"
echo "  3) Daftar file log di HDFS /tmp/logs/\$(whoami)/logs/"
echo "  4) Isi salah satu file log (membuktikan log benar-benar terbaca)"
