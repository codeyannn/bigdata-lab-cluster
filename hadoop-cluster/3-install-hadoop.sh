#!/usr/bin/env bash
# Install Apache Hadoop 3.5.0 multi-node cluster (run on .201 master)
set -euo pipefail # Abort on error to avoid half-configured cluster

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" # Folder holding inventory and hostmap
INVENTORY="${SCRIPT_DIR}/inventory.txt" # All 18 nodes
WORKERS_FILE_SRC="${SCRIPT_DIR}/workers.txt" # 17 worker IPs
HOSTMAP="${SCRIPT_DIR}/hostmap.csv" # IP,hostname,role mapping from step 2
LAB_USER="${LAB_USER:-bigdata2026}" # Hadoop OS user on every node
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # Mass-SSH options
HADOOP_VERSION="3.5.0" # Requested Apache Hadoop version
HADOOP_TGZ="hadoop-${HADOOP_VERSION}.tar.gz" # Release tarball name
HADOOP_URL="https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/${HADOOP_TGZ}" # Primary mirror
HADOOP_FALLBACK_URL="https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/${HADOOP_TGZ}" # Archive fallback
HADOOP_HOME="/opt/hadoop" # Standard install path on every node
JAVA17_HOME="/usr/lib/jvm/java-17-openjdk-amd64" # Required JDK for Hadoop 3.5.0 daemons
REPLICATION="3" # HDFS replica count, safe for 17 DataNodes

echo "[hadoop] resolving master hostname from hostmap..." # Hadoop configs prefer hostname over raw IP
MASTER_HOST="$(awk -F, '$1=="192.168.110.201" {print $2}' "${HOSTMAP}" 2>/dev/null || echo "")" # Lookup .201 hostname
if [[ -z "${MASTER_HOST}" || "${MASTER_HOST}" == "unknown" ]]; then # Fallback when discovery missing
  MASTER_HOST="192.168.110.201" # Use IP directly so cluster still works
fi # End of master resolution
echo "[hadoop] master identifier: ${MASTER_HOST}" # Show which address workers will dial

echo "[hadoop] building workers hostname list..." # YARN/HDFS need worker hostnames, not IPs
> "${SCRIPT_DIR}/.workers.hostnames" # Truncate staged workers file
while read -r wip || [[ -n "${wip}" ]]; do # Read 17 worker IPs
  [[ -z "${wip}" || "${wip}" == \#* ]] && continue # Skip comments
  whost="$(awk -F, -v ip="${wip}" '$1==ip {print $2}' "${HOSTMAP}")" # Map IP to original hostname
  if [[ -z "${whost}" || "${whost}" == "unknown" ]]; then # Fallback to IP when hostname unknown
    whost="${wip}" # Keep IP so node is still reachable
  fi # End of fallback
  echo "${whost}" >> "${SCRIPT_DIR}/.workers.hostnames" # Append to staged list
done < "${WORKERS_FILE_SRC}" # End of worker loop
cat "${SCRIPT_DIR}/.workers.hostnames" # Display final worker roster

echo "[hadoop] downloading Hadoop ${HADOOP_VERSION} once on master..." # Single download saves lab bandwidth
cd /tmp # Use temp dir for large tarball
if [[ ! -f "${HADOOP_TGZ}" ]]; then # Download only when missing
  curl -fSL -o "${HADOOP_TGZ}" "${HADOOP_URL}" || curl -fSL -o "${HADOOP_TGZ}" "${HADOOP_FALLBACK_URL}" # Try mirror then archive
fi # End of download guard
ls -lh "${HADOOP_TGZ}" # Show tarball size for sanity check

install_hadoop_one() { # Function installs Hadoop on a single node
  local ip="$1" # Target node address
  local is_master="0" # Flag for namenode-specific dirs
  if [[ "${ip}" == "192.168.110.201" ]]; then # Detect master node
    is_master="1" # Mark master for namenode dir creation
  fi # End of master detection
  echo "=== [${ip}] hadoop install start ===" # Log boundary
  scp ${SSH_OPTS} "/tmp/${HADOOP_TGZ}" "${LAB_USER}@${ip}:/tmp/${HADOOP_TGZ}" # Copy tarball via LAN (fast, no internet needed)
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo mkdir -p /opt && sudo tar -xzf /tmp/${HADOOP_TGZ} -C /opt && sudo rm -rf ${HADOOP_HOME} && sudo mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME}" # Extract into /opt/hadoop
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo chown -R ${LAB_USER}:${LAB_USER} ${HADOOP_HOME}" # Give lab user ownership for daemon writes
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "mkdir -p ${HADOOP_HOME}/dfs/data" # DataNode storage dir on every node
  if [[ "${is_master}" == "1" ]]; then # Extra dir only on master
    ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "mkdir -p ${HADOOP_HOME}/dfs/name" # NameNode metadata dir on master
  fi # End of master dir branch
  echo "=== [${ip}] hadoop install OK ===" # Success marker
} # End of installer function

echo "[hadoop] distributing Hadoop to all 18 nodes..." # Copy phase, no config yet
FAILED=0 # Failure counter
while read -r ip || [[ -n "${ip}" ]]; do # Loop full inventory
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  if ! install_hadoop_one "${ip}"; then # Install per node with error capture
    echo "=== [${ip}] HADOOP INSTALL FAILED ===" >&2 # Report without aborting
    FAILED=$((FAILED + 1)) # Count failure
  fi # End of error handling
done < "${INVENTORY}" # End of distribution loop

echo "[hadoop] writing cluster XML configs locally for distribution..." # Build configs once, push to all
TMP_CONF="$(mktemp -d)" # Temp dir for config staging
cat > "${TMP_CONF}/core-site.xml" <<EOF # Master address + temp dir, required on every node
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://${MASTER_HOST}:9000</value>
  </property>
  <property>
    <name>hadoop.tmp.dir</name>
    <value>/opt/hadoop/tmp</value>
  </property>
</configuration>
EOF
cat > "${TMP_CONF}/hdfs-site.xml" <<EOF # Replication 3 + LAN UI :9870 + WebHDFS for workers
<configuration>
  <property>
    <name>dfs.replication</name>
    <value>${REPLICATION}</value>
  </property>
  <property>
    <name>dfs.namenode.name.dir</name>
    <value>file:///opt/hadoop/dfs/name</value>
  </property>
  <property>
    <name>dfs.datanode.data.dir</name>
    <value>file:///opt/hadoop/dfs/data</value>
  </property>
  <property>
    <name>dfs.namenode.http-address</name>
    <value>0.0.0.0:9870</value>
  </property>
  <property>
    <name>dfs.webhdfs.enabled</name>
    <value>true</value>
  </property>
  <property>
    <name>dfs.client.use.datanode.hostname</name>
    <value>false</value>
  </property>
  <property>
    <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
    <value>false</value>
  </property>
</configuration>
EOF
cat > "${TMP_CONF}/mapred-site.xml" <<EOF # Force MapReduce to run on YARN, not local mode
<configuration>
  <property>
    <name>mapreduce.framework.name</name>
    <value>yarn</value>
  </property>
</configuration>
EOF
cat > "${TMP_CONF}/yarn-site.xml" <<EOF # Point workers to master ResourceManager + shuffle service
<configuration>
  <property>
    <name>yarn.resourcemanager.hostname</name>
    <value>${MASTER_HOST}</value>
  </property>
  <property>
    <name>yarn.nodemanager.aux-services</name>
    <value>mapreduce_shuffle</value>
  </property>
</configuration>
EOF
cp "${SCRIPT_DIR}/.workers.hostnames" "${TMP_CONF}/workers" # Reuse discovered roster as Hadoop workers file

echo "[hadoop] pushing configs + env to all nodes..." # Config phase after binaries exist
while read -r ip || [[ -n "${ip}" ]]; do # Loop inventory for config push
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  scp ${SSH_OPTS} "${TMP_CONF}/core-site.xml" "${TMP_CONF}/hdfs-site.xml" "${TMP_CONF}/mapred-site.xml" "${TMP_CONF}/yarn-site.xml" "${TMP_CONF}/workers" "${LAB_USER}@${ip}:${HADOOP_HOME}/etc/hadoop/" # Copy 5 files into Hadoop conf dir
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "grep -q 'JAVA_HOME=${JAVA17_HOME}' ${HADOOP_HOME}/etc/hadoop/hadoop-env.sh || echo 'export JAVA_HOME=${JAVA17_HOME}' >> ${HADOOP_HOME}/etc/hadoop/hadoop-env.sh" # Lock daemon JDK to Java 17 (Java 25 unsupported by Hadoop 3.5.0)
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "grep -q 'HADOOP_HOME=/opt/hadoop' ~/.bashrc || { echo 'export HADOOP_HOME=/opt/hadoop' >> ~/.bashrc; echo 'export PATH=\$PATH:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin' >> ~/.bashrc; }" # Persist Hadoop CLI on PATH
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "mkdir -p /opt/hadoop/tmp && chown -R ${LAB_USER}:${LAB_USER} /opt/hadoop/tmp || sudo mkdir -p /opt/hadoop/tmp" # Ensure tmp dir exists
done < "${INVENTORY}" # End of config loop

rm -rf "${TMP_CONF}" # Clean staged configs from master temp
echo "[hadoop] install + config done with ${FAILED} failure(s). Next: run 4-start-cluster.sh (formats NameNode once)." # Handoff message
exit "${FAILED}" # Exit code equals failed node count
