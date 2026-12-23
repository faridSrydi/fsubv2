# Fsub v2 — Pure Rust Multi-FileSharing Bot + Seller Tracking & Web Dashboard

Migrasi penuh `fsubbeta-main` (Python/Pyrogram) ke **Pure Rust** (`tokio` + `reqwest` HTTP/2 + `axum` + `mongodb` + `redis`) dengan konsumsi RAM sangat rendah (~30–60 MiB untuk ratusan bot sekaligus), **100% fitur tetap dipertahankan**, serta integrasi penuh **Sistem Pencatatan Seller + Web Admin Dashboard + Seller Mini App**.

## Keunggulan Utama
- **Ultra-Ringan (Zero Python & Zero `.session` files):** Semua Child FileSharing Bot berjalan dalam 1 proses Rust di atas shared HTTP/2 connection pool — tidak perlu restart server setiap kali `/buatbot`, `/gantibot`, atau `/pindah`.
- **100% Drop-In Compatible dengan MongoDB `fsubbeta-main`:** Seluruh koleksi (`bot`, `expired.users`, `plan`, `backup`, `protect`, `owner`, `admin`, `channeldb`, `chfsub`, `starttext`, `textbutton`, `botuser`, `akses`, `listmode`, `linklistmode`, `modevvip`, `vviptext`, `chanelvvip`, `hargavvipdb`, `textpaymentvvip`, `posttext`, `mediapost`, `buttonpost`, `font`, `fakebutton`) tetap identik.
- **100% Feature Parity:**
  - Main Bot: `/start`, `/buatbot`, `/cancel`, `/paid`, `/status`, `/fsub`, `/fsubpro`, `/exfsub`, `/upgrade`, `/info`/`/infobot`, `/keban`/`/gantibot`, `/setowner`, `/set`, `/cekmauhabis`, `/cekexpired`, `/restart`, `/getbot`/`/listbot`, `/abis`, `/pindah`, `/br`, `/fake`/`/cancelfake`/`/cancelallfake`, scheduler harian 05:30 WIB.
  - Child FileSharing Bots: Channel DB auto-Share Link, `/start` base64 single & batch delivery, Force-Sub multi-channel (`reback_fsub`), Fake Button (600s TTL), List Mode, Protect Content, `/setting` (11 submenu lengkap), `/batch`, `/genlink`, `/broadcast`/`/br`, `/users`, `/info`, `/id` interactive picker, `/ping`, Mode VVIP (`/join`/`/joinvvip` + bukti pembayaran + 1-time invite link), Konten Editor (`/edit`/`/editkonten`), 40-Font Unicode Generator, `/addadmin`/`/deladmin`/`/listadmin`, `/addbutton`/`/delbutton`/`/listbutton`, `/setdb`, `/fake`.
- **Sistem Pencatatan Seller & Web Dashboard:**
  - Perintah Seller: `/mysales`, `/setor`, tombol inline `✏️ Koreksi / Batal` khusus seller + persetujuan Owner.
  - Web Admin Dashboard (`/` & `/login`): System stats (CPU/RAM/RSS/Disk), Kelola Bot Fsub (Hot Start/Restart/Stop/Delete, Expiry, Plan, Fake Button, DM Owner, Add Bot), Akses Belum Deploy, Sales & Seller (Omset, Tagihan, Setoran, Koreksi, MoM/YoY, Harga Paket, CSV Export), Broadcast dengan **modal spinner animasi real-time**, dan **Live Logs WebSocket**.
  - Seller Telegram Mini App (`/seller-webapp`): Verifikasi kriptografis HMAC-SHA256 `initData`, ringkasan penjualan pribadi & ajukan setoran 1 klik.

## Struktur Workspace
```text
fsubv2/
├── Cargo.toml
├── .env.example
├── templates/
│   ├── login.html
│   ├── dashboard.html
│   └── seller_webapp.html
├── deploy/
│   ├── fsub-server.service
│   └── install_vps.sh
├── .github/workflows/fsub-v2.yml
└── rust-core/
    ├── crates/
    │   ├── fsub-config/   # Konfigurasi strict env
    │   ├── fsub-db/       # MongoDB + Redis/RAM cache + Seller Ledger
    │   ├── fsub-bot/      # HTTP/2 Multi-Bot Engine (Main Bot + Child Bots + 40 Fonts)
    │   └── fsub-web/      # Axum Admin Dashboard, Sales API, Cloudflared & WS Logs
    └── bin/
        └── fsub-server/   # Binary tunggal produksi
```

## Quick Start & Deploy VPS
```bash
cp .env.example .env
nano .env
sudo bash deploy/install_vps.sh
sudo fsub-v2 start
sudo fsub-v2 logs
```
