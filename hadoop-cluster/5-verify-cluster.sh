#!/usr/bin/env bash
# Verify lab cluster health: ping, SSH, Java, Hadoop daemons, HDFS/YARN reports (run on .201)
set -euo pipefail # Fail fast so broken node is visible immediately

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" # Locate inventory next to script
INVENTORY="${SCRIPT_DIR}/inventory.txt" # All 18 lab IPs
LAB_USER="${LAB_USER:-bigdata2026}" # Shared lab account
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # Mass-check SSH options
MASTER_IP="192.168.110.201" # Master for HDFS/YARN summary commands
REPORT="${SCRIPT_DIR}/report.csv" # Evidence file for lab assistant

echo "ip,ping,ssh,hostname,java17,hadoop_version" > "${REPORT}" # Reset CSV report with header

check_one() { # Function checks a single node and appends CSV row
  local ip="$1" # Target node address
  local ping_ok="fail" # Default ping status
  local ssh_ok="fail" # Default SSH status
  local hname="unknown" # Default hostname value
  local java_ok="fail" # Default Java 17 status
  local hadoop_v="unknown" # Default Hadoop version value
  if ping -c1 -W2 "${ip}" >/dev/null 2>&1; then # One fast ICMP probe
    ping_ok="ok" # Mark reachable
  fi # End of ping probe
  if ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "echo ok" >/dev/null 2>&1; then # Test SSH login non-interactively
    ssh_ok="ok" # Mark SSH working
    hname="$(ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "hostname" 2>/dev/null || echo unknown)" # Fetch original hostname
    if ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "/usr/lib/jvm/java-17-openjdk-amd64/bin/java -version" >/dev/null 2>&1; then # Verify Hadoop JDK present
      java_ok="ok" # Mark Java 17 ready
    fi # End of Java check
    hadoop_v="$(ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "/opt/hadoop/bin/hadoop version 2>/dev/null | head -n1" || echo unknown)" # Capture Hadoop version string
  fi # End of SSH branch
  echo "${ip},${ping_ok},${ssh_ok},${hname},${java_ok},\"${hadoop_v}\"" | tee -a "${REPORT}" # Append row and show live progress
} # End of single-node checker

echo "[verify] sweeping 18 nodes (ping + SSH + Java)..." # Fast per-node sweep phase
while read -r ip || [[ -n "${ip}" ]]; do # Read inventory for sweep
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  check_one "${ip}" # Check this node
done < "${INVENTORY}" # End of sweep loop

echo "[verify] jps on master (expect NameNode, ResourceManager)..." # Daemon process check
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "jps" # List Java daemons on master

echo "[verify] HDFS report (expect 17 live DataNodes)..." # Storage layer summary
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/hdfs dfsadmin -report | head -n 60" # Show first 60 lines of report

echo "[verify] YARN nodes (expect 17 RUNNING NodeManagers)..." # Compute layer summary
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; /opt/hadoop/bin/yarn node -list" # List YARN workers

echo "[verify] smoke test: write + read small HDFS file..." # End-to-end proof for practicum
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; echo 'halo-hadoop-lab' | /opt/hadoop/bin/hdfs dfs -put - /smoke-test.txt; /opt/hadoop/bin/hdfs dfs -cat /smoke-test.txt" # Put then cat test file

echo "[verify] DONE. Full table saved to ${REPORT}." # Final evidence pointer
