#!/usr/bin/env bash
# Start Hadoop multi-node cluster: format NameNode once, then start DFS + YARN (run on .201)
set -euo pipefail # Stop on error because half-started cluster is confusing

LAB_USER="${LAB_USER:-bigdata2026}" # Hadoop OS user owning /opt/hadoop
HADOOP_HOME="/opt/hadoop" # Install path set by 3-install-hadoop.sh
MASTER_IP="192.168.110.201" # Master node address for log hints
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # SSH options for pre-checks

echo "[start] pre-check: passwordless SSH from master to workers..." # start-dfs.sh SSHes to every worker
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "echo master-ssh-ok" # Sanity check local SSH path
cat "${HOME}/.ssh/id_ed25519.pub" 2>/dev/null | head -c 60 || true # Show key fingerprint prefix for debug
echo "" # Newline after key preview

echo "[start] loading Hadoop env for current shell..." # Ensure hdfs/yarn CLIs resolve in this session
export HADOOP_HOME="${HADOOP_HOME}" # Export install path
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin" # Add Hadoop CLIs to PATH
export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64" # Force Java 17 for daemons (Hadoop 3.5.0 requirement)

echo "[start] formatting NameNode ONLY if not formatted before..." # Re-format wipes HDFS, so guard it strictly
if ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "test -f ${HADOOP_HOME}/dfs/name/current/VERSION"; then # Detect existing metadata
  echo "[start] NameNode already formatted, skipping format (safe)." # Skip to preserve existing data
else # First-time start branch
  echo "[start] first start detected, formatting NameNode now..." # One-time metadata initialization
  ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA_HOME}; ${HADOOP_HOME}/bin/hdfs namenode -format -force" # Non-interactive format
fi # End of format guard

echo "[start] starting HDFS (NameNode on master, DataNodes on workers)..." # Brings up port 9870 + 9000
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA_HOME}; ${HADOOP_HOME}/sbin/start-dfs.sh" # Launch DFS daemons via workers file

echo "[start] starting YARN (ResourceManager + NodeManagers)..." # Brings up port 8088 for jobs
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA_HOME}; ${HADOOP_HOME}/sbin/start-yarn.sh" # Launch YARN daemons

echo "[start] starting HistoryServer for completed jobs (optional but useful for lab)..." # Enables job history UI on :19888
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA_HOME}; ${HADOOP_HOME}/bin/mapred --daemon start historyserver || true" # Ignore failure if already running

echo "[start] DONE. Check UIs: http://${MASTER_IP}:9870 (HDFS) and http://${MASTER_IP}:8088 (YARN)." # Handoff to verification step
echo "[start] Next: ./5-verify-cluster.sh" # Pointer to next script
