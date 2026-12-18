#!/usr/bin/env bash
# Praktikum Big Data Analysis - Tugas 4a: Aktifkan YARN Log Aggregation (server side)
#
# Jalankan di MASTER (192.168.110.201) sebagai user bigdata2026.
#
# Latar belakang:
#   Pada cluster 17 PC, setiap job YARN menghasilkan log container di disk lokal
#   NodeManager tempat job itu jalan. Kalau ada banyak user yang submit job,
#   log tercecer di 17 PC berbeda dan sulit dicari. YARN Log Aggregation memindahkan
#   log container ke HDFS (/tmp/logs/<user>/logs/<appId>/) sehingga semua user bisa
#   akses log dari satu tempat. Inilah "satu basis log" yang dipakai banyak user.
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

MASTER_IP="192.168.110.201"
SECONDARY_IP="192.168.110.219"
LAB_USER="bigdata2026"
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"
HADOOP_CONF="${HADOOP_HOME}/etc/hadoop"
WORKER_IPS="$(for i in $(seq 202 218); do echo "192.168.110.$i"; done | tr '\n' ' ')"
ALL_IPS="${MASTER_IP} ${SECONDARY_IP} ${WORKER_IPS}"
RETAIN_SECONDS="${RETAIN_SECONDS:-604800}"   # 7 hari = 604800 detik

remote() {
  local ip="$1"; shift
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "$@"
}

# Fungsi: salin helper python untuk edit property XML (regex, supaya komentar XML tidak hilang)
push_prop_helper() {
  local ip="$1"
  remote "${ip}" "cat > /tmp/set-hadoop-prop.py" <<'PYEOF'
import re
import sys

path, prop, value = sys.argv[1], sys.argv[2], sys.argv[3]

with open(path, "r", encoding="utf-8") as fh:
    text = fh.read()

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

set_prop_on() {
  local ip="$1" file="$2" prop="$3" value="$4"
  push_prop_helper "${ip}"
  remote "${ip}" "sudo python3 /tmp/set-hadoop-prop.py '${file}' '${prop}' '${value}'"
}

echo "=============================================================="
echo " AKTIFKAN YARN LOG AGGREGATION KE HDFS"
echo "=============================================================="

# --- Backup ---
STAMP="bak-logagg-$(date +%Y%m%d-%H%M%S)"
echo "[1] Backup yarn-site.xml di 18 node (suffix .${STAMP}) ..."
for ip in ${ALL_IPS}; do
  remote "${ip}" "cp -n ${HADOOP_CONF}/yarn-site.xml ${HADOOP_CONF}/yarn-site.xml.${STAMP} 2>/dev/null; true"
done

# --- Set property log aggregation di semua node ---
echo "[2] Menulis property log aggregation di 18 node ..."
for ip in ${ALL_IPS}; do
  # Aktifkan pengumpulan log container ke HDFS
  set_prop_on "${ip}" "${HADOOP_CONF}/yarn-site.xml" "yarn.log-aggregation.enable" "true"
  # Simpan log yang sudah diagregasi selama 7 hari
  set_prop_on "${ip}" "${HADOOP_CONF}/yarn-site.xml" "yarn.log-aggregation.retain-seconds" "${RETAIN_SECONDS}"
  # Format file log yang diagregasi
  set_prop_on "${ip}" "${HADOOP_CONF}/yarn-site.xml" "yarn.log-aggregation.file-formats" "File,IndexedFile"
  # Berapa lama aggregator memeriksa log yang bisa dihapus
  set_prop_on "${ip}" "${HADOOP_CONF}/yarn-site.xml" "yarn.log-aggregation.retain-check-interval-seconds" "3600"
  # Folder lokal tempat NodeNodeManager menulis log container SEBELUM diagregasi.
  # Dipakai /opt/hadoop/logs karena sudah dimiliki user lab (tidak perlu sudo saat tulis).
  set_prop_on "${ip}" "${HADOOP_CONF}/yarn-site.xml" "yarn.nodemanager.log-dir" "/opt/hadoop/logs/container"
  # Pastikan foldernya ada dan bisa ditulis user lab
  remote "${ip}" "mkdir -p /opt/hadoop/logs/container && chown -R ${LAB_USER}:${LAB_USER} /opt/hadoop/logs"
done

# --- Restart YARN supaya config baru terbaca ---
echo "[3] Restart YARN (ResourceManager + NodeManager di 17 worker) ..."
"${HADOOP_HOME}/sbin/stop-yarn.sh" >/dev/null 2>&1 || true
sleep 10
"${HADOOP_HOME}/sbin/start-yarn.sh" >/dev/null 2>&1
echo "[3] Menunggu NodeManager registering ..."
sleep 25

# --- Verifikasi ---
echo "[4] Status NodeManager:"
yarn node -list 2>/dev/null | sed 's/^/    /'

echo
echo "[5] Cek property di master:"
grep -A1 -E 'yarn.log-aggregation.enable|yarn.nodemanager.log-dir' "${HADOOP_CONF}/yarn-site.xml" | sed 's/^/    /'

echo
echo "=== LOG AGGREGATION AKTIF ==="
echo "Untuk memakai: 1) jalankan skrip 13-tugas4-verifikasi-log.sh dari worker"
echo "                2) atau submit job manual, lalu cek /tmp/logs/\$(whoami)/logs/ di HDFS"
