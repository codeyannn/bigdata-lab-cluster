#!/usr/bin/env bash
# Setup base layer on all nodes: hosts mapping, Java 17+25, Python Big Data (run on .201)
set -euo pipefail # Fail fast to keep 18 nodes consistent

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" # Locate script folder for inventory files
INVENTORY="${SCRIPT_DIR}/inventory.txt" # Full 18-node list
HOSTMAP="${SCRIPT_DIR}/hostmap.csv" # IP-to-hostname mapping, filled by discovery
REQ_FILE="${SCRIPT_DIR}/requirements.txt" # Python Big Data dependencies
LAB_USER="${LAB_USER:-bigdata2026}" # Shared lab account on every node
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # Safe mass-SSH options
JAVA17_HOME="/usr/lib/jvm/java-17-openjdk-amd64" # Hadoop daemon JAVA_HOME (Apache requires Java 17)
JAVA25_VERSION="25.0.4" # Requested general-purpose Java version for lab use

echo "[base] discovering original hostnames (kept as-is)..." # Hostnames are NOT renamed per lab policy
echo "ip,hostname,role" > "${HOSTMAP}.new" # Reset discovery output with CSV header
while read -r ip || [[ -n "${ip}" ]]; do # Iterate every lab IP
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip blanks and comments
  role="datanode-nodemanager-worker" # Default role is worker node
  if [[ "${ip}" == "192.168.110.201" ]]; then # Master IP gets special role
    role="namenode-resourcemanager-master" # Mark .201 as Hadoop master
  fi # End of role selection
  hname="$(ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "hostname" 2>/dev/null || echo "unknown")" # Fetch remote hostname
  echo "${ip},${hname},${role}" | tee -a "${HOSTMAP}.new" # Record mapping and show progress
done < "${INVENTORY}" # Feed full inventory into discovery loop
mv "${HOSTMAP}.new" "${HOSTMAP}" # Replace old mapping with fresh discovery result

echo "[base] building unified /etc/hosts block..." # All nodes need identical name resolution
HOSTS_BLOCK="$(awk -F, 'NR>1 && $2!="" && $2!="unknown" {print $1" "$2}' "${HOSTMAP}")" # Convert CSV to hosts lines
echo "${HOSTS_BLOCK}" # Display mapping for operator review
echo "${HOSTS_BLOCK}" > "${SCRIPT_DIR}/.hosts.lab" # Stage hosts snippet for distribution

install_base_one() { # Function installs base software on one node
  local ip="$1" # Target node address
  echo "=== [${ip}] base install start ===" # Per-host log boundary
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo apt-get update -y" # Refresh package index remotely
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo apt-get install -y openjdk-17-jdk python3 python3-pip python3-venv git curl net-tools htop pdsh" # Install Java 17 plus lab tools
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo apt-get install -y openjdk-25-jdk || echo '[base] openjdk-25-jdk not in apt, will try manual download'" # Try Java 25 from Ubuntu repo first
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" bash -s <<EOS # Run multi-line fallback installer remotely
set -e # Stop remote block on first error
if ! java -version 2>&1 | grep -q "25"; then # Check if Java 25 already present
  echo "[base] attempting manual Temurin JDK 25 install..." # Fallback path when apt lacks Java 25
  cd /tmp # Use temp dir for download
  # Download Eclipse Temurin 25 as fallback binary (official OpenJDK distribution)
  if curl -fSL -o jdk25.tar.gz "https://api.adoptium.net/v3/binary/latest/25/ga/linux/x64/jdk/hotspot/normal/eclipse"; then # Fetch JDK 25 tarball
    sudo mkdir -p /usr/lib/jvm/temurin-25 # Create install dir for manual JDK
    sudo tar -xzf jdk25.tar.gz -C /usr/lib/jvm/temurin-25 --strip-components=1 # Extract JDK into place
    sudo update-alternatives --install /usr/bin/java java /usr/lib/jvm/temurin-25/bin/java 2500 || true # Register java binary
    sudo update-alternatives --install /usr/bin/javac javac /usr/lib/jvm/temurin-25/bin/javac 2500 || true # Register javac binary
  else # Handle download failure gracefully
    echo "[base] WARNING: JDK 25 download failed, continuing with Java 17 only" # Cluster still works on Java 17
  fi # End of download branch
fi # End of Java 25 check
java -version # Show default java version for log
/usr/lib/jvm/java-17-openjdk-amd64/bin/java -version # Prove Java 17 exists for Hadoop
EOS
  echo "=== [${ip}] base install OK ===" # Success marker
} # End of base installer function

distribute_hosts_one() { # Function appends lab mapping to remote /etc/hosts
  local ip="$1" # Target node address
  while read -r line || [[ -n "${line}" ]]; do # Read each mapping line
    [[ -z "${line}" ]] && continue # Skip empty lines
    ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "grep -qxF '${line}' /etc/hosts || echo '${line}' | sudo tee -a /etc/hosts >/dev/null" # Append only if missing (idempotent)
  done < "${SCRIPT_DIR}/.hosts.lab" # Feed staged hosts snippet
  echo "[${ip}] /etc/hosts synced" # Confirm per host
} # End of hosts distributor

echo "[base] distributing /etc/hosts to all nodes..." # Name resolution must precede Hadoop config
while read -r ip || [[ -n "${ip}" ]]; do # Loop inventory again for hosts sync
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  distribute_hosts_one "${ip}" # Sync mapping to this node
done < "${INVENTORY}" # End of hosts loop

echo "[base] installing base software on all nodes (this takes a while)..." # Heavy apt + pip stage
FAILED=0 # Failure counter for summary
while read -r ip || [[ -n "${ip}" ]]; do # Loop inventory for software install
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip comments
  if ! install_base_one "${ip}"; then # Install and capture failure per node
    echo "=== [${ip}] BASE FAILED ===" >&2 # Report failure without stopping others
    FAILED=$((FAILED + 1)) # Count failure
  fi # End of error handling
  sleep 2 # Gentle pause to protect lab switch
done < "${INVENTORY}" # End of install loop

echo "[base] installing Python Big Data libs on master (workers get them via Hadoop client step)..." # Keep pip logs readable
pip3 install --upgrade pip # Upgrade pip for reliable wheel installs
pip3 install -r "${REQ_FILE}" # Install pandas, pyspark 3.5.0, jupyterlab, etc.

echo "[base] finished with ${FAILED} failure(s). Hostmap saved to ${HOSTMAP}." # Final summary
exit "${FAILED}" # Exit code reflects failed node count
