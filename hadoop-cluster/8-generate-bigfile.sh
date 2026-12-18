#!/bin/bash
echo "Memulai pembuatan file 10GB dari README.txt..."

# Ambil file sumber
cp /opt/hadoop/README.txt /tmp/bigfile_10gb.txt

# Gandakan isi file secara eksponensial sebanyak 23 kali
# 2^23 x 1.3 KB = Sekitar 10.9 GB
for i in {1..23}; do
  cat /tmp/bigfile_10gb.txt /tmp/bigfile_10gb.txt > /tmp/temp_pengganda.txt
  mv /tmp/temp_pengganda.txt /tmp/bigfile_10gb.txt
  
  # Tampilkan progress setiap 3 putaran biar tidak terlalu penuh di layar
  if (( i % 3 == 0 || i == 23 )); then
    echo "Putaran ke-$i: Ukuran file sekarang -> $(du -h /tmp/bigfile_10gb.txt | cut -f1)"
  fi
done

echo "Selesai! File berhasil dibuat."
echo "Lokasi: /tmp/bigfile_10gb.txt"
