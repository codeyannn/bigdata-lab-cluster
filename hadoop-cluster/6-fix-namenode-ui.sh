#!/usr/bin/env bash
# Expose NameNode UI :9870 + HDFS files to workers .202-.218 (run on .201 master)
set -euo pipefail # Stop on error to avoid half-open firewall state

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" # Locate folder with inventory list
INVENTORY="${SCRIPT_DIR}/inventory.txt" # All 18 lab IPs for mass fix
LAB_USER="${LAB_USER:-bigdata2026}" # Shared lab account on every node
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # Safe mass-SSH options
HADOOP_HOME="/opt/hadoop" # Install path created by 3-install-hadoop.sh
MASTER_IP="192.168.110.201" # NameNode address workers must reach
LAB_SUBNET="192.168.110.128/25" # Lab subnet matching netmask 255.255.255.128
JAVA17_HOME="/usr/lib/jvm/java-17-openjdk-amd64" # Required JDK for Hadoop 3.5.0 daemons

echo "[ui-fix] step 1: patch hdfs-site.xml on master to listen on all interfaces..." # Bind UI to LAN, not localhost only
HDFS_SITE="${HADOOP_HOME}/etc/hadoop/hdfs-site.xml" # Target config file path
python3 - "${HDFS_SITE}" <<'PY' # Use python for safe XML merge without breaking existing keys
import xml.etree.ElementTree as ET # Standard XML parser, no extra dependency
import sys # Access CLI argument for file path
path = sys.argv[1] # Read config path from bash argument
tree = ET.parse(path) # Load existing hdfs-site.xml
root = tree.getroot() # Get <configuration> root element
wanted = { # Desired properties for LAN-wide UI + file access
    "dfs.namenode.http-address": "0.0.0.0:9870", # Listen UI on every NIC so workers can open :9870
    "dfs.webhdfs.enabled": "true", # Enable WebHDFS REST so files work via HTTP too
    "dfs.client.use.datanode.hostname": "false", # Use IP for DataNode traffic, stable with static IPs
    "dfs.namenode.datanode.registration.ip-hostname-check": "false", # Skip strict reverse-DNS check in lab
} # End of desired properties map
existing = {p.findtext("name"): p for p in root.findall("property")} # Index existing properties by name
for k, v in wanted.items(): # Iterate required keys
    if k in existing: # Update value when key already exists
        existing[k].find("value").text = v # Overwrite old value in place
    else: # Create new property block when missing
        prop = ET.SubElement(root, "property") # Append new <property> node
        ET.SubElement(prop, "name").text = k # Set property name child
        ET.SubElement(prop, "value").text = v # Set property value child
ET.indent(tree, space="  ") # Pretty-print with 2-space indent
tree.write(path, encoding="unicode", xml_declaration=True) # Save back preserving XML header
print("[ui-fix] hdfs-site.xml patched") # Confirm for bash log
PY

echo "[ui-fix] step 2: distribute patched hdfs-site.xml to all nodes..." # Workers need identical UI/client settings
while read -r ip || [[ -n "${ip}" ]]; do # Loop inventory for config push
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip blanks and comments
  scp ${SSH_OPTS} "${HDFS_SITE}" "${LAB_USER}@${ip}:${HADOOP_HOME}/etc/hadoop/hdfs-site.xml" # Copy patched file
  echo "[ui-fix] pushed to ${ip}" # Per-host confirmation
done < "${INVENTORY}" # End of distribution loop

echo "[ui-fix] step 3: open Hadoop ports on every node firewall..." # UFW blocks :9870 by default on Ubuntu
open_ports_one() { # Function opens 5 Hadoop ports on one node
  local ip="$1" # Target node address
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo ufw allow from ${LAB_SUBNET} to any port 9870 proto tcp || true" # Allow NameNode UI from lab only
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo ufw allow from ${LAB_SUBNET} to any port 9000 proto tcp || true" # Allow HDFS RPC for file read/write
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo ufw allow from ${LAB_SUBNET} to any port 9864 proto tcp || true" # Allow DataNode data transfer
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo ufw allow from ${LAB_SUBNET} to any port 8088 proto tcp || true" # Allow YARN UI from lab only
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo ufw allow from ${LAB_SUBNET} to any port 19888 proto tcp || true" # Allow HistoryServer UI
  echo "[ui-fix] firewall opened on ${ip}" # Confirm per host
} # End of firewall function
while read -r ip || [[ -n "${ip}" ]]; do # Loop inventory for firewall
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  open_ports_one "${ip}" # Apply rules to this node
done < "${INVENTORY}" # End of firewall loop

echo "[ui-fix] step 4: restart HDFS without formatting (data safe)..." # Restart applies new bind address
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA17_HOME}; ${HADOOP_HOME}/sbin/stop-dfs.sh || true" # Stop old daemons, ignore if already stopped
sleep 5 # Wait for ports to release before restart
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "export JAVA_HOME=${JAVA17_HOME}; ${HADOOP_HOME}/sbin/start-dfs.sh" # Start with new hdfs-site.xml
sleep 10 # Wait for NameNode UI to come up

echo "[ui-fix] step 5: verify UI listens on 0.0.0.0:9870..." # Prove daemon bound to LAN
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "ss -tlnp | grep 9870 || sudo ss -tlnp | grep 9870" # Show listening socket
ssh ${SSH_OPTS} "${LAB_USER}@${MASTER_IP}" "curl -s -o /dev/null -w '%{http_code}' http://localhost:9870/; echo ' <- master local UI'" # Master self-check must print 200

echo "[ui-fix] step 6: verify 2 sample workers can reach UI + files..." # Spot-check before full sweep
for test_ip in 192.168.110.202 192.168.110.203; do # Test first two workers as sample
  ssh ${SSH_OPTS} "${LAB_USER}@${test_ip}" "curl -s -o /dev/null -w '%{http_code}' http://${MASTER_IP}:9870/; echo ' <- UI from ${test_ip}'" # UI must return 200
  ssh ${SSH_OPTS} "${LAB_USER}@${test_ip}" "export JAVA_HOME=${JAVA17_HOME}; ${HADOOP_HOME}/bin/hdfs dfs -ls hdfs://${MASTER_IP}:9000/ || ${HADOOP_HOME}/bin/hdfs dfs -ls /" # File listing must succeed
done # End of sample test loop

echo "[ui-fix] DONE. Workers open browser to http://${MASTER_IP}:9870 and run: hdfs dfs -ls /" # Final usage hint
echo "[ui-fix] If sample OK, run ./5-verify-cluster.sh for full 18-node sweep." # Pointer to full verification
