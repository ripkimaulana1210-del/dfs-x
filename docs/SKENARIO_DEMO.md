# Skenario Presentasi dan Demo DFS-X (maks. 10 menit)

## Urutan Presentasi

| Waktu | Bagian | Narasi / tindakan |
| --- | --- | --- |
| 0:00–0:40 | Pembuka | Jelaskan masalah: node tunggal menjadi titik kegagalan dan kapasitas I/O terbatas. Kenalkan DFS-X sebagai mini distributed file system dengan satu Master dan beberapa Data Node. |
| 0:40–1:20 | Tujuan dan arsitektur | Tunjukkan slide topologi. Master mengatur metadata, lokasi chunk, dan recovery; Data Node menyimpan chunk serta replika. |
| 1:20–2:00 | Cara kerja | Terangkan chunk 256 KiB, checksum SHA-256, replication factor 2, dan penyimpanan atomic. |
| 2:00–2:40 | Implementasi | Tunjukkan halaman Storage, monitoring cluster, serta alur API. |
| 2:40–4:00 | Upload dan inspector | Unggah berkas contoh, pilih berkas itu, lalu tunjukkan checksum, jumlah chunk, lokasi replika, dan status kesehatan. |
| 4:00–5:40 | Fault recovery | Hentikan Data Node kedua, tunggu status OFFLINE, kemudian perlihatkan event re-replikasi. Unduh berkas saat satu node tidak aktif. |
| 5:40–6:10 | Integritas | Bandingkan SHA-256 unduhan dengan berkas asal. Tunjukkan status recovery dan data cluster. |
| 6:10–7:30 | Benchmark | Tampilkan workload 100 berkas/50 MB, throughput, waktu akses, speedup, efficiency, dan skala node. Sebutkan secara eksplisit apakah data berasal dari Docker atau multi-proses lokal. |
| 7:30–8:30 | Analisis | Jelaskan bottleneck yang tampak. Jika speedup < 1 atau jumlah node lebih banyak tidak membantu, sampaikan hasil apa adanya. |
| 8:30–9:10 | Kesimpulan | Rangkum chunking, replikasi, checksum, dan pemulihan; tutup dengan batasan pengujian yang belum tersedia. Sisakan waktu untuk pertanyaan. |

## Persiapan Demo Docker

Jalankan dari root project sebelum presentasi:

```powershell
docker compose up -d --build
docker compose ps
```

Pastikan `/api/cluster/status` menunjukkan satu Master dan tiga Data Node ONLINE. Buka `http://localhost:8000/`, siapkan berkas contoh kecil, dan pastikan hasil benchmark yang akan ditampilkan memiliki `source_mode` dan timestamp yang jelas.

Saat demonstrasi, unggah file dari UI. Pilih file pada daftar dan perlihatkan checksum, chunk, replica node IDs, dan status kesehatan. Kemudian jalankan:

```powershell
docker compose stop datanode-2
```

Pantau status serta `/api/cluster/events` sampai ada event `NODE_OFFLINE` dan event re-replikasi. Unduh file yang sama, simpan, dan cocokkan checksum SHA-256. Setelah demonstrasi, pulihkan node:

```powershell
docker compose start datanode-2
```

Jangan menyebut failure recovery berhasil apabila cluster Docker belum benar-benar menjalani urutan ini. Jika Docker tidak tersedia, gunakan mode multi-proses untuk demo fitur dan jelaskan bahwa penghentian proses lokal bukan pengujian container.

## Pemeriksaan Checksum

PowerShell:

```powershell
Get-FileHash .\sample.bin -Algorithm SHA256
Get-FileHash .\sample-download.bin -Algorithm SHA256
```

Nilai `Hash` harus identik. Pastikan download selesai sebelum membandingkan. Untuk demo akhir, tunjukkan pula grafik hasil eksperimen yang bersumber dari file JSON/CSV terbaru.
