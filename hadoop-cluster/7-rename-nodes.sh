#!/bin/bash
for i in {202..219}; do
  echo "Mengganti nama ke pc$i"
  ssh -n -t "bigdata2026@192.168.110.$i" "sudo hostnamectl set-hostname pc$i && sudo sed -i 's/127.0.1.1.*/127.0.1.1 pc$i/g' /etc/hosts"
done
echo "Selesai! Silakan restart HDFS."
