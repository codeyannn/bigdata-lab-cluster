#!/usr/bin/env bash
# Provision static IPs via Netplan on all lab PCs from master (run on .201)
set -euo pipefail # Stop on first error for safe mass rollout

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)" # Resolve folder containing this script
INVENTORY="${SCRIPT_DIR}/inventory.txt" # List of all 18 lab IPs
LAB_USER="${LAB_USER:-bigdata2026}" # Shared lab username, override via env if needed
INTERFACE="${INTERFACE:-eno1}" # Lab LAN interface name (confirmed eno1)
NETMASK_CIDR="25" # CIDR for 255.255.255.128 (/25 = 126 usable hosts)
GATEWAY="192.168.110.129" # Lab gateway address in 192.168.110.128/25 subnet
DNS_LIST="[192.168.110.129, 1.1.1.1]" # Primary lab DNS plus public fallback
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10" # Auto-accept new keys with 10s timeout

echo "[netplan] checking inventory file: ${INVENTORY}..." # Validate input before touching network
if [[ ! -f "${INVENTORY}" ]]; then # Abort if inventory is missing
  echo "[netplan] ERROR: inventory.txt not found" >&2 # Print error to stderr
  exit 1 # Exit with failure code
fi # End of inventory check

if [[ -z "${LAB_PASSWORD:-}" ]]; then # Use env password if provided, else prompt once securely
  read -rsp "[netplan] Enter password for ${LAB_USER} (used only for initial key copy): " LAB_PASSWORD # Silent password prompt
  echo "" # Newline after silent input
  export LAB_PASSWORD # Export so sshpass subprocess can read it
fi # End of password handling

echo "[netplan] ensuring master SSH key exists..." # Key-based login avoids repeated passwords
if [[ ! -f "${HOME}/.ssh/id_ed25519.pub" ]]; then # Create key only when missing
  ssh-keygen -t ed25519 -N "" -f "${HOME}/.ssh/id_ed25519" # Generate passwordless ed25519 keypair
fi # End of key generation check

echo "[netplan] installing sshpass for initial bootstrap (if missing)..." # sshpass allows one-time password login
sudo apt-get update -y # Refresh apt cache on master
sudo apt-get install -y sshpass openssh-client # Install helpers for mass SSH

provision_one() { # Function provisions a single PC by IP
  local ip="$1" # Target PC address, e.g. 192.168.110.202
  echo "=== [${ip}] start ===" # Log boundary per host for readable output

  echo "[${ip}] pushing master SSH key (one-time password use)..." # Enable future passwordless logins
  SSHPASS="${LAB_PASSWORD}" sshpass -e ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "mkdir -p ~/.ssh && chmod 700 ~/.ssh" # Ensure remote .ssh dir
  ssh-keygen -R "${ip}" >/dev/null 2>&1 || true # Remove stale host key to avoid mismatch error
  SSHPASS="${LAB_PASSWORD}" sshpass -e ssh-copy-id -o StrictHostKeyChecking=no -o ConnectTimeout=10 "${LAB_USER}@${ip}" # Copy master pubkey

  echo "[${ip}] writing Netplan static config for ${INTERFACE}..." # Build YAML with same IP made persistent
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo cp -n /etc/netplan/*.yaml /tmp/ 2>/dev/null || true" # Best-effort backup hint (non-fatal)
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo tee /etc/netplan/99-lab-static.yaml >/dev/null" <<EOF # Write static config remotely
network:
  version: 2
  ethernets:
    ${INTERFACE}:
      dhcp4: false
      addresses: [${ip}/${NETMASK_CIDR}]
      routes:
        - to: default
          via: ${GATEWAY}
      nameservers:
        addresses: ${DNS_LIST}
EOF

  echo "[${ip}] applying Netplan (60s timeout guard)..." # Apply with timeout to avoid hanging mass run
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "sudo timeout 60 netplan apply" # Apply new static route, capped at 60s

  echo "[${ip}] verifying gateway and internet..." # Confirm network still works after change
  ssh ${SSH_OPTS} "${LAB_USER}@${ip}" "ping -c2 ${GATEWAY} && ping -c2 1.1.1.1" # Ping gateway then public DNS
  echo "=== [${ip}] OK ===" # Success marker per host
} # End of single-host function

FAILED=0 # Counter for failed hosts
while read -r ip || [[ -n "${ip}" ]]; do # Read inventory line by line, handle last line without newline
  [[ -z "${ip}" || "${ip}" == \#* ]] && continue # Skip empty lines and comments
  if ! provision_one "${ip}"; then # Run provisioning and catch per-host failure
    echo "=== [${ip}] FAILED ===" >&2 # Mark failure without aborting whole loop
    FAILED=$((FAILED + 1)) # Increment failure counter
  fi # End of per-host error handling
  sleep 2 # Small pause to avoid flooding the switch
done < "${INVENTORY}" # Feed inventory file into loop

echo "[netplan] finished with ${FAILED} failure(s)." # Final summary for operator
exit "${FAILED}" # Exit code equals failure count (0 means all OK)
