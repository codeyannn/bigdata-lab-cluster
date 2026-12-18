#!/usr/bin/env bash
# Bootstrap target PC once via physical access (enables remote automation later)
set -euo pipefail # Exit on error, undefined var, or pipe failure

LAB_USER="bigdata2026" # Lab username, must be identical on all 18 PCs
MASTER_IP="192.168.110.201" # Master file server IP hosting this script

echo "[bootstrap] updating apt package index..." # Refresh package list before install
sudo apt-get update -y # Update local apt cache

echo "[bootstrap] installing openssh-server and curl..." # SSH is required for remote control, curl for testing
sudo apt-get install -y openssh-server curl # Install SSH server and curl tool

echo "[bootstrap] enabling and starting SSH service..." # Make SSH persistent across reboots
sudo systemctl enable --now ssh # Enable autostart and start SSH immediately

echo "[bootstrap] ensuring lab user exists: ${LAB_USER}..." # Guarantee the shared lab account exists
if ! id "${LAB_USER}" >/dev/null 2>&1; then # Check if user is missing
  sudo adduser --disabled-password --gecos "" "${LAB_USER}" # Create user without interactive password prompt
fi # End of user existence check

echo "[bootstrap] granting passwordless sudo to ${LAB_USER}..." # Needed so master scripts can run apt/netplan remotely
echo "${LAB_USER} ALL=(ALL) NOPASSWD:ALL" | sudo tee "/etc/sudoers.d/90-${LAB_USER}" >/dev/null # Write sudoers drop-in file
sudo chmod 0440 "/etc/sudoers.d/90-${LAB_USER}" # Apply strict sudoers file permission

echo "[bootstrap] preparing authorized_keys file..." # Prepare file where master public key will be stored
sudo -u "${LAB_USER}" mkdir -p "/home/${LAB_USER}/.ssh" # Create .ssh directory for lab user
sudo -u "${LAB_USER}" touch "/home/${LAB_USER}/.ssh/authorized_keys" # Create empty authorized_keys if missing
sudo -u "${LAB_USER}" chmod 700 "/home/${LAB_USER}/.ssh" # Secure directory permission for SSH
sudo -u "${LAB_USER}" chmod 600 "/home/${LAB_USER}/.ssh/authorized_keys" # Secure file permission for SSH

echo "[bootstrap] opening firewall for SSH if ufw is active..." # Prevent firewall from blocking master connection
if sudo ufw status 2>/dev/null | grep -q "Status: active"; then # Detect active UFW firewall
  sudo ufw allow OpenSSH # Allow SSH port 22 through firewall
fi # End of firewall check

echo "[bootstrap] hostname and IP summary:" # Show identity so technician can record it into hostmap.csv
hostname # Print current hostname (kept as-is per lab policy)
hostname -I || true # Print current IPs, ignore error if none

echo "[bootstrap] DONE. Next: master ${MASTER_IP} will push its SSH key to this PC." # Final instruction for technician
