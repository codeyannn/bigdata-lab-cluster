#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 3: Turnover NameNode dan Secondary NameNode
#
# Jalankan script ini di MASTER (192.168.110.201) sebagai user bigdata2026.
# Worker tidak bisa stop/start daemon, karena itu operasi ini wajib di master.
#
# Peran yang ditukar:
#   Sebelum : .201 = NameNode + ResourceManager, .219 = Secondary NameNode (2NN)
#   Sesudah : .219 = NameNode,                 .201 = Secondary NameNode (2NN)
#
# Pemakaian:
#   ./11-tugas3-turnover-namenode.sh status    # lihat posisi saat ini
#   ./11-tugas3-turnover-namenode.sh repair    # kembalikan config worker ke master
#   ./11-tugas3-turnover-namenode.sh promote   # .219 jadi NameNode, .201 jadi 2NN
#   ./11-tugas3-turnover-namenode.sh failback  # kembalikan: .201 jadi NameNode lagi
#
# CATATAN PENTING: script ini mengubah core-site.xml (fs.defaultFS) dan
# hdfs-site.xml (secondary.http-address) di 18 node lalu me-restart DataNode.
# Jalankan satu tahap demi satu tahap, jangan diinterupsi di tengah.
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

MASTER_IP="192.168.110.201"          # Host yang menjalankan script ini
SECONDARY_IP="192.168.110.219"      # Host cadangan yang akan jadi NameNode
LAB_USER="bigdata2026"              # User lab yang sama di semua node
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
HADOOP_CONF="${HADOOP_HOME}/etc/hadoop"
NN_DIR="/opt/hadoop/dfs/name/current"                 # Folder metadata NameNode
NN2_DIR="/opt/hadoop/tmp/dfs/namesecondary/current"   # Folder checkpoint Secondary NameNode
WORKER_IPS="$(for i in $(seq 202 218); do echo "192.168.110.$i"; done | tr '\n' ' ')"
ALL_IPS="${MASTER_IP} ${SECONDARY_IP} ${WORKER_IPS}"

# ================== HELPER ==================

# Fungsi: cek script dijalankan di master
require_master() {
  LOCAL_IP=$(hostname -I 2>/dev/null | awk '{print $1}' || echo "")
  if [ "${LOCAL_IP}" != "${MASTER_IP}" ]; then
    echo "[ERROR] Script ini harus dijalankan di MASTER (${MASTER_IP})." >&2
    echo "        IP mesin ini: ${LOCAL_IP:-tidak terbaca}" >&2
    exit 1
  fi
}

# Fungsi: ssh ke node lain sebagai user lab
remote() {
  local ip="$1"; shift
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "$@"
}

# Fungsi: salin helper python untuk edit property XML ke node tujuan.
# Helper ini memakai regex (bukan ElementTree) supaya komentar di dalam
# file konfigurasi Hadoop tidak ikut terhapus.
push_prop_helper() {
  local ip="$1"
  remote "${ip}" "cat > /tmp/set-hadoop-prop.py" <<'PYEOF'
import re
import sys

path, prop, value = sys.argv[1], sys.argv[2], sys.argv[3]

with open(path, "r", encoding="utf-8") as fh:
    text = fh.read()

# Cocokkan blok <property> yang punya <name>prop</name> lalu ganti <value>-nya
pattern = re.compile(
    r"(<name>\s*" + re.escape(prop) + r"\s*</name>\s*<value>)(.*?)(</value>)",
    re.S,
)

if pattern.search(text):
    new_text = pattern.sub(lambda m: m.group(1) + value + m.group(3), text, count=1)
    action = "updated"
else:
    block = (
        "  <property>\n"
        f"    <name>{prop}</name>\n"
        f"    <value>{value}</value>\n"
        "  </property>\n"
    )
    new_text = text.replace("</configuration>", block + "</configuration>")
    action = "added"

with open(path, "w", encoding="utf-8") as fh:
    fh.write(new_text)

print(f"[set-prop] {action}: {prop} = {value}  ({path})")
PYEOF
}

# Fungsi: ubah satu property XML Hadoop di node tertentu
set_prop_on() {
  local ip="$1" file="$2" prop="$3" value="$4"
  push_prop_helper "${ip}"
  remote "${ip}" "sudo python3 /tmp/set-hadoop-prop.py '${file}' '${prop}' '${value}'"
}

# Fungsi: backup konfigurasi di semua node
backup_configs() {
  local stamp="$1"
  echo "[backup] Menyimpan salinan konfigurasi dengan suffix .${stamp} ..."
  for ip in ${ALL_IPS}; do
    remote "${ip}" "cp -n ${HADOOP_CONF}/core-site.xml ${HADOOP_CONF}/core-site.xml.${stamp} 2>/dev/null; cp -n ${HADOOP_CONF}/hdfs-site.xml ${HADOOP_CONF}/hdfs-site.xml.${stamp} 2>/dev/null; cp -n ${HADOOP_CONF}/yarn-site.xml ${HADOOP_CONF}/yarn-site.xml.${stamp} 2>/dev/null; true"
  done
  echo "[backup] Selesai. Cara rollback manual: cp ${HADOOP_CONF}/core-site.xml.<stamp> ${HADOOP_CONF}/core-site.xml"
}

# Fungsi: baca transaction id (txid) fsimage terakhir di sebuah folder
read_fsimage_txid() {
  local dir="$1"
  ls -1 "${dir}" 2>/dev/null \
    | grep -oE 'fsimage_[0-9]+' \
    | sed 's/fsimage_//' \
    | sort -n \
    | tail -1 \
    || true
}

# Fungsi: txid fsimage yang dimiliki Secondary NameNode
secondary_txid() {
  remote "${SECONDARY_IP}" "ls -1 ${NN2_DIR} 2>/dev/null | grep -oE 'fsimage_[0-9]+' | sed 's/fsimage_//' | sort -n | tail -1" | tr -d '[:space:]'
}

# Fungsi: cek daemon apa yang jalan di sebuah host
daemons_on() {
  local ip="$1"
  remote "${ip}" "jps 2>/dev/null | awk '{print \$2}'" | tr -d '\r' | tr '\n' ' '
}

# Fungsi: restart DataNode di semua worker.
# WAJIB: DataNode menyimpan alamat NameNode saat start, jadi setelah fs.defaultFS
# berubah, DataNode harus di-restart agar daftar ke NameNode yang baru.
restart_datanodes() {
  echo "[datanode] Restart DataNode di 17 worker ..."
  local ok=0 fail=0
  for ip in ${WORKER_IPS}; do
    if remote "${ip}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ${HADOOP_HOME}/bin/hdfs --daemon stop datanode >/dev/null 2>&1; ${HADOOP_HOME}/bin/hdfs --daemon start datanode >/dev/null 2>&1" >/dev/null 2>&1; then
      ok=$(( ok + 1 ))
      printf "  %s ok\n" "${ip}"
    else
      fail=$(( fail + 1 ))
      printf "  %s GAGAL\n" "${ip}"
    fi
  done
  echo "[datanode] Selesai: ${ok} berhasil, ${fail} gagal."
  echo "[datanode] Beri waktu 30 detik agar semua DataNode registering ke NameNode baru."
  sleep 30
}

# Fungsi: cek kesehatan cluster setelah pergantian
verify_cluster() {
  echo
  echo "=== VERIFIKASI CLUSTER ==="
  echo "[1] Daemon yang berjalan:"
  echo "    master .201    : $(daemons_on "${MASTER_IP}")"
  echo "    secondary .219 : $(daemons_on "${SECONDARY_IP}")"
  echo "[2] Laporan DataNode (harus 17 Live, 0 Dead):"
  hdfs dfsadmin -report 2>/dev/null | grep -E 'Live datanodes|Dead datanodes|^Name:|Total blocks' | sed 's/^/    /' || true
  echo "[3] Isi HDFS root:"
  hdfs dfs -ls / 2>/dev/null | sed 's/^/    /' || true
  echo "[4] Sample file praktikum:"
  hdfs dfs -ls /praktikum 2>/dev/null | sed 's/^/    /' || echo "    (folder /praktikum tidak ada)"
  echo "[5] fsimage txid:"
  echo "    master    : $(read_fsimage_txid "${NN_DIR}")"
  echo "    secondary : $(secondary_txid)"
}

# Fungsi: tunda eksekusi sampai pengguna mengonfirmasi
confirm() {
  local prompt="$1"
  if [ "${AUTO_YES:-0}" = "1" ]; then
    echo "[confirm] ${prompt} -> AUTO_YES=1, lanjut otomatis."
    return 0
  fi
  echo
  printf "%s [ketik 'ya' untuk lanjut]: " "${prompt}"
  read -r answer
  if [ "${answer}" != "ya" ]; then
    echo "[stop] Dihentikan oleh pengguna. Tidak ada perubahan lebih lanjut."
    exit 0
  fi
}

# ================== STATUS ==================
do_status() {
  echo "=============================================================="
  echo " STATUS TURNOVER NAME NODE / SECONDARY NAME NODE"
  echo "=============================================================="
  echo "fs.defaultFS di master  : $(grep -A1 'fs.defaultFS' ${HADOOP_CONF}/core-site.xml | grep -oE 'hdfs://[^<]+' || echo '?')"
  echo "secondary.http-address  : $(grep -A1 'dfs.namenode.secondary.http-address' ${HADOOP_CONF}/hdfs-site.xml | grep -oE '[0-9.]+:9868' || echo '?')"
  echo
  echo "Daemon di master    .201 : $(daemons_on "${MASTER_IP}")"
  echo "Daemon di secondary .219 : $(daemons_on "${SECONDARY_IP}")"
  echo
  echo "fsimage txid master    : $(read_fsimage_txid "${NN_DIR}")"
  echo "fsimage txid secondary : $(secondary_txid)"
  echo
  echo "DataNode:"
  hdfs dfsadmin -report 2>/dev/null | grep -E 'Live datanodes|Dead datanodes' | sed 's/^/  /' || true
}

# ================== PROMOTE ==================
do_promote() {
  echo "=============================================================="
  echo " PROMOTE: .219 menjadi NameNode, .201 menjadi Secondary NameNode"
  echo "=============================================================="

  echo "[cek] Pastikan NameNode jalan di master dan 2NN jalan di .219 ..."
  if ! jps 2>/dev/null | grep -q NameNode; then
    echo "[ERROR] NameNode tidak jalan di master. Jalankan ./4-start-cluster.sh dulu." >&2
    exit 1
  fi
  if ! remote "${SECONDARY_IP}" "jps 2>/dev/null | grep -qi SecondaryNameNode"; then
    echo "[ERROR] Secondary NameNode tidak jalan di .219." >&2
    echo "        Start dulu: ssh ${LAB_USER}@${SECONDARY_IP} '${HADOOP_HOME}/bin/hdfs --daemon start secondarynamenode'" >&2
    exit 1
  fi

  confirm "Lanjut tahap 1 (siapkan checkpoint 2NN selalu segar)?"

  # ---------- TAHAP 1: percepat checkpoint supaya 2NN selalu punya fsimage segar ----------
  echo
  echo "--- TAHAP 1: set periode checkpoint 60 detik di 18 node ---"
  for ip in ${ALL_IPS}; do
    set_prop_on "${ip}" "${HADOOP_CONF}/hdfs-site.xml" "dfs.namenode.checkpoint.period" "60"
    set_prop_on "${ip}" "${HADOOP_CONF}/hdfs-site.xml" "dfs.secondary.namenode.checkpoint.period" "60"
  done

  echo "[tahap 1] Restart NameNode (master) dan Secondary NameNode (.219) agar config baru terbaca ..."
  hdfs --daemon stop namenode >/dev/null 2>&1 || true
  sleep 5
  hdfs --daemon start namenode >/dev/null 2>&1
  remote "${SECONDARY_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ${HADOOP_HOME}/bin/hdfs --daemon stop secondarynamenode >/dev/null 2>&1; sleep 3; ${HADOOP_HOME}/bin/hdfs --daemon start secondarynamenode >/dev/null 2>&1" || true
  sleep 20

  echo "[tahap 1] Memaksa NameNode menyimpan namespace, lalu menunggu 2NN menarik checkpoint ..."
  if ! hdfs dfsadmin -saveNamespace >/dev/null 2>&1; then
    echo "[tahap 1] saveNamespace tidak tersedia, pakai safemode enter/leave ..."
    hdfs dfsadmin -safemode enter >/dev/null 2>&1 || true
    sleep 5
    hdfs dfsadmin -safemode leave >/dev/null 2>&1 || true
  fi

  MASTER_TX=$(read_fsimage_txid "${NN_DIR}")
  echo "[tahap 1] txid fsimage master    : ${MASTER_TX}"
  echo "[tahap 1] menunggu 2NN menarik checkpoint (maks 240 detik) ..."
  for i in $(seq 1 40); do
    SEC_TX=$(secondary_txid)
    if [ -n "${SEC_TX}" ] && [ -n "${MASTER_TX}" ] && [ "${SEC_TX}" -ge "${MASTER_TX}" ]; then
      echo "[tahap 1] 2NN sudah punya checkpoint txid ${SEC_TX}. Lanjut."
      break
    fi
    echo "[tahap 1]  Secondary txid ${SEC_TX:-belum ada} < master txid ${MASTER_TX}, tunggu 6 detik ..."
    sleep 6
  done
  SEC_TX=$(secondary_txid)
  if [ -z "${SEC_TX}" ] || [ -z "${MASTER_TX}" ] || [ "${SEC_TX}" -lt "${MASTER_TX}" ]; then
    echo "[PERINGATAN] 2NN belum sinkron dengan master (master ${MASTER_TX:-?}, 2NN ${SEC_TX:-?})." >&2
    echo "            Lanjut tetap aman karena metadata akan diambil dari 2NN," >&2
    echo "            tetapi ada kemungkinan transaksi terakhir belum tercakup." >&2
    confirm "Lanjut promo spite 2NN belum sinkron?"
  fi

  confirm "Lanjut tahap 2 (stop NameNode di master)?"

  # ---------- TAHAP 2: stop NameNode di master ----------
  echo
  echo "--- TAHAP 2: stop NameNode di master ---"
  hdfs --daemon stop namenode
  sleep 8
  if jps 2>/dev/null | grep -q NameNode; then
    echo "[ERROR] NameNode di master masih jalan. Batal." >&2
    exit 1
  fi
  echo "[tahap 2] NameNode master sudah stop. Tidak ada transaksi baru yang masuk."

  confirm "Lanjut tahap 3 (siapkan metadata NameNode di .219)?"

  # ---------- TAHAP 3: siapkan metadata NameNode di .219 ----------
  echo
  echo "--- TAHAP 3: siapkan metadata NameNode di .219 ---"

  # 3a. Ambil fsimage + md5 dari checkpoint 2NN (ini inti "promosi")
  echo "[tahap 3] Menyalin fsimage dari checkpoint 2NN (.219) ..."
  remote "${SECONDARY_IP}" "ls -1 ${NN2_DIR}" | sed 's/^/    /'
  FSIMAGE_NAME=$(remote "${SECONDARY_IP}" "ls -1 ${NN2_DIR} | grep -oE 'fsimage_[0-9]+' | sort -n | tail -1" | tr -d '[:space:]')
  if [ -z "${FSIMAGE_NAME}" ]; then
    echo "[ERROR] Tidak ada fsimage di checkpoint 2NN. Batal." >&2
    exit 1
  fi
  echo "[tahap 3] fsimage yang dipromosikan: ${FSIMAGE_NAME}"

  # 3b. Siapkan folder metadata NameNode di .219
  remote "${SECONDARY_IP}" "mkdir -p ${NN_DIR} && rm -f ${NN_DIR}/VERSION && rm -f ${NN_DIR}/edits_inprogress_*"

  # 3c. fsimage + md5 disalin di dalam mesin .219 (tidak lewat master, lebih cepat)
  remote "${SECONDARY_IP}" "cp -a ${NN2_DIR}/${FSIMAGE_NAME} ${NN2_DIR}/${FSIMAGE_NAME}.md5 ${NN_DIR}/"

  # 3d. Salin juga edits in-progress dari master supaya transaksi terakhir tidak hilang
  echo "[tahap 3] Menyalin edits in-progress dari master ke .219 ..."
  EDITS_LOCAL=$(ls -1 "${NN_DIR}" 2>/dev/null | grep -E '^edits' || true)
  if [ -n "${EDITS_LOCAL}" ]; then
    for f in ${EDITS_LOCAL}; do
      # Script ini berjalan di master, jadi file edits bisa disalin lokal tanpa SSH
      cp -f "${NN_DIR}/${f}" "/tmp/${f}" 2>/dev/null || continue
      scp ${SSH_OPTS} "/tmp/${f}" "${LAB_USER}@${SECONDARY_IP}:${NN_DIR}/${f}" >/dev/null 2>&1 || true
      rm -f "/tmp/${f}"
    done
    echo "[tahap 3] Edits yang disalin: ${EDITS_LOCAL}"
  else
    echo "[tahap 3] Tidak ada edits in-progress di master (checkpoint sudah mencakup semua transaksi)."
  fi
  remote "${SECONDARY_IP}" "chown -R ${LAB_USER}:${LAB_USER} /opt/hadoop/dfs/name && ls -la ${NN_DIR}"

  confirm "Lanjut tahap 4 (tukar konfigurasi di 18 node)?"

  # ---------- TAHAP 4: tukar konfigurasi ----------
  echo
  echo "--- TAHAP 4: tukar konfigurasi di 18 node ---"
  backup_configs "bak-promote-$(date +%Y%m%d-%H%M%S)"

  for ip in ${ALL_IPS}; do
    # NameNode sekarang ada di .219
    set_prop_on "${ip}" "${HADOOP_CONF}/core-site.xml" "fs.defaultFS" "hdfs://${SECONDARY_IP}:9000"
    # Secondary NameNode sekarang ada di .201 (tukar peran)
    set_prop_on "${ip}" "${HADOOP_CONF}/hdfs-site.xml" "dfs.namenode.secondary.http-address" "${MASTER_IP}:9868"
  done

  confirm "Lanjut tahap 5 (start NameNode di .219 dan 2NN di .201)?"

  # ---------- TAHAP 5: start daemon di lokasi baru ----------
  echo
  echo "--- TAHAP 5: start NameNode di .219, Secondary NameNode di .201 ---"
  remote "${SECONDARY_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ${HADOOP_HOME}/bin/hdfs --daemon start namenode"
  sleep 15
  echo "[tahap 5] Memulai Secondary NameNode di master (peran ditukar) ..."
  hdfs --daemon start secondarynamenode >/dev/null 2>&1 || true
  sleep 5
  echo "[tahap 5] Daemon master    : $(daemons_on "${MASTER_IP}")"
  echo "[tahap 5] Daemon secondary : $(daemons_on "${SECONDARY_IP}")"

  confirm "Lanjut tahap 6 (restart DataNode di 17 worker agar daftar ke NameNode baru)?"

  # ---------- TAHAP 6: restart DataNode ----------
  echo
  echo "--- TAHAP 6: restart DataNode di 17 worker ---"
  restart_datanodes

  verify_cluster

  echo
  echo "=== PROMOTE SELESAI ==="
  echo "NameNode sekarang     : ${SECONDARY_IP} (.219)"
  echo "Secondary NameNode    : ${MASTER_IP} (.201)"
  echo "ResourceManager       : ${MASTER_IP} (.201) - tidak dipindah"
  echo "Web UI NameNode       : http://${SECONDARY_IP}:9870"
  echo "Web UI Secondary NN   : http://${MASTER_IP}:9868"
  echo
  echo "Untuk mengembalikan: ./11-tugas3-turnover-namenode.sh failback"
}

# ================== FAILBACK ==================
do_failback() {
  echo "=============================================================="
  echo " FAILBACK: .201 kembali jadi NameNode, .219 kembali jadi 2NN"
  echo "=============================================================="

  if ! remote "${SECONDARY_IP}" "jps 2>/dev/null | grep -q NameNode"; then
    echo "[ERROR] NameNode tidak sedang jalan di .219. Jalankan status dulu." >&2
    exit 1
  fi

  confirm "Lanjut tahap 1 (stop NameNode di .219)?"

  echo
  echo "--- TAHAP 1: stop NameNode di .219 ---"
  remote "${SECONDARY_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ${HADOOP_HOME}/bin/hdfs --daemon stop namenode" || true
  sleep 10
  echo "[tahap 1] NameNode .219 sudah stop."

  # Take metadata from the checkpoint that the 2NN on .201 has been maintaining
  echo "[tahap 1] Mengambil fsimage dari checkpoint 2NN yang ada di master ..."
  MASTER_TX=$(read_fsimage_txid "${NN_DIR}")
  echo "[tahap 1] txid fsimage master : ${MASTER_TX:-?}"

  confirm "Lanjut tahap 2 (siapkan metadata NameNode di master)?"

  echo
  echo "--- TAHAP 2: siapkan metadata NameNode di master ---"
  if [ -d "${NN2_DIR}" ] && [ -n "$(read_fsimage_txid "${NN2_DIR}")" ]; then
    FSIMAGE_NAME=$(read_fsimage_txid "${NN2_DIR}")
    FSIMAGE_NAME="fsimage_$(printf '%016d' "${FSIMAGE_NAME}")"
    echo "[tahap 2] Mengembalikan ${FSIMAGE_NAME} dari checkpoint 2NN di master ..."
    rm -f "${NN_DIR}/VERSION"
    cp -a "${NN2_DIR}/${FSIMAGE_NAME}" "${NN2_DIR}/${FSIMAGE_NAME}.md5" "${NN_DIR}/" 2>/dev/null || true
  fi
  # Salin edits in-progress dari .219 supaya transaksi terakhir tidak hilang
  echo "[tahap 2] Menyalin edits dari .219 ke master ..."
  remote "${SECONDARY_IP}" "ls -1 ${NN_DIR} 2>/dev/null | grep -E '^edits'" | while read -r f; do
    [ -z "${f}" ] && continue
    scp ${SSH_OPTS} "${LAB_USER}@${SECONDARY_IP}:${NN_DIR}/${f}" "/tmp/${f}" >/dev/null 2>&1 || true
    cp -f "/tmp/${f}" "${NN_DIR}/${f}" 2>/dev/null || true
    rm -f "/tmp/${f}"
  done
  ls -la "${NN_DIR}" | sed 's/^/    /'

  confirm "Lanjut tahap 3 (tukar konfigurasi kembali ke .201)?"

  echo
  echo "--- TAHAP 3: tukar konfigurasi di 18 node ---"
  backup_configs "bak-failback-$(date +%Y%m%d-%H%M%S)"
  for ip in ${ALL_IPS}; do
    set_prop_on "${ip}" "${HADOOP_CONF}/core-site.xml" "fs.defaultFS" "hdfs://${MASTER_IP}:9000"
    set_prop_on "${ip}" "${HADOOP_CONF}/hdfs-site.xml" "dfs.namenode.secondary.http-address" "${SECONDARY_IP}:9868"
  done

  confirm "Lanjut tahap 4 (start NameNode di .201 dan 2NN di .219)?"

  echo
  echo "--- TAHAP 4: start NameNode di .201, Secondary NameNode di .219 ---"
  hdfs --daemon stop secondarynamenode >/dev/null 2>&1 || true
  hdfs --daemon start namenode
  sleep 15
  remote "${SECONDARY_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; ${HADOOP_HOME}/bin/hdfs --daemon start secondarynamenode" || true
  sleep 5
  echo "[tahap 4] Daemon master    : $(daemons_on "${MASTER_IP}")"
  echo "[tahap 4] Daemon secondary : $(daemons_on "${SECONDARY_IP}")"

  confirm "Lanjut tahap 5 (restart DataNode di 17 worker)?"

  echo
  echo "--- TAHAP 5: restart DataNode di 17 worker ---"
  restart_datanodes

  verify_cluster

  echo
  echo "=== FAILBACK SELESAI ==="
  echo "NameNode sekarang     : ${MASTER_IP} (.201)"
  echo "Secondary NameNode    : ${SECONDARY_IP} (.219)"
  echo "Web UI NameNode       : http://${MASTER_IP}:9870"
  echo "Web UI Secondary NN   : http://${SECONDARY_IP}:9868"
}

# ================== REPAIR ==================
# Perbaikan konfigurasi yang tertinggal: worker masih menunjuk NameNode lama.
# Contoh kasus: sesi sebelumnya mengubah fs.defaultFS ke .219 untuk uji failover
# manual, tetapi failover dibatalkan sehingga config worker tidak dikembalikan.
do_repair() {
  echo "=============================================================="
  echo " REPAIR: kembalikan konfigurasi semua node ke master (.201)"
  echo "=============================================================="
  echo "Target konfigurasi:"
  echo "  fs.defaultFS                    : hdfs://${MASTER_IP}:9000"
  echo "  dfs.namenode.secondary.http-address : ${SECONDARY_IP}:9868"
  echo

  confirm "Lanjut perbaikan konfigurasi di 18 node?"

  echo
  echo "--- Tahap 1: backup konfigurasi ---"
  backup_configs "bak-repair-$(date +%Y%m%d-%H%M%S)"

  echo
  echo "--- Tahap 2: kembalikan fs.defaultFS dan secondary.http-address ---"
  for ip in ${ALL_IPS}; do
    set_prop_on "${ip}" "${HADOOP_CONF}/core-site.xml" "fs.defaultFS" "hdfs://${MASTER_IP}:9000"
    set_prop_on "${ip}" "${HADOOP_CONF}/hdfs-site.xml" "dfs.namenode.secondary.http-address" "${SECONDARY_IP}:9868"
  done

  confirm "Lanjut tahap 3 (restart DataNode di 17 worker)?"

  echo
  echo "--- Tahap 3: restart DataNode di 17 worker ---"
  restart_datanodes

  verify_cluster

  echo
  echo "=== REPAIR SELESAI ==="
  echo "Verifikasi dari worker: hdfs dfs -ls /"
  echo "Kalau masih refused, cek lagi: grep -A1 fs.defaultFS /opt/hadoop/etc/hadoop/core-site.xml"
}

# ================== MAIN ==================
require_master
case "${1:-status}" in
  status)   do_status ;;
  repair)   do_repair ;;
  promote)  do_promote ;;
  failback) do_failback ;;
  *)
    echo "Pemakaian: $0 [status|repair|promote|failback]" >&2
    exit 1
    ;;
esac
