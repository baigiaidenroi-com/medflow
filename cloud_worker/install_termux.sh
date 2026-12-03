#!/data/data/com.termux/files/usr/bin/bash
set -e
echo "========================================================================="
echo "  MEDFLOW STUDIO V13.0 PRO — CAI DAT TU DONG 1-CLICK ANDROID WORKER 24/7 (AUTO-UPDATE + GAS SYNC)"
echo "  (0 VND • IP Viet Nam Khong Chan Bot • Khong Can Sua Key • Tu Chay 24/7)"
echo "========================================================================="

# 1. Giu CPU tinh khi tat man hinh
termux-wake-lock || true

# 2. Cap nhat & cai dat cong cu chuan (khong hoi y/n)
export DEBIAN_FRONTEND=noninteractive
yes | pkg update -y || pkg update -y
pkg install -y python ffmpeg nodejs aria2 curl git || true

# 3. Cai dat yt-dlp moi nhat + thu vien boc bang nhanh
pip install --upgrade pip || true
pip install --upgrade yt-dlp requests youtube-transcript-api

# 4. Tao thu muc MedFlow & tai file worker V9.6.1 AUTO-RECONNECT TURBO moi nhat
mkdir -p "$HOME/medflow" "$HOME/.termux/boot"
RAW_BASE="https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/cloud_worker"
curl -fsSL "$RAW_BASE/medflow_cloud_worker.py" -o "$HOME/medflow/worker.py"

# 5. Tao kich ban chay 24/7 tu dong cap nhat & tu hoi phuc khi rot mang
cat << 'EOF' > "$HOME/medflow/start_247.sh"
#!/data/data/com.termux/files/usr/bin/bash
termux-wake-lock || true
export WORKER_MODE="HOME_DAEMON"
export HOME_POLL_SEC="3"
export HOME_PARALLEL_DL="3"
export CLOUD_PACING_SEC="0.2"
export CLOUD_MAX_RUNTIME_SEC="86400"
RAW_URL="https://raw.githubusercontent.com/baigiaidenroi-com/medflow/main/cloud_worker/medflow_cloud_worker.py"
while true; do
  TS=$(date +%s)
  echo "[MedFlow] Dang kiem tra ban Worker moi nhat tu GitHub..."
  if curl -fsSL -H "Cache-Control: no-cache" "${RAW_URL}?t=${TS}" -o "$HOME/medflow/worker.py.tmp" && [ -s "$HOME/medflow/worker.py.tmp" ]; then
    mv -f "$HOME/medflow/worker.py.tmp" "$HOME/medflow/worker.py"
    echo "[MedFlow] Da cap nhat worker.py moi nhat tu GitHub ✓"
  else
    rm -f "$HOME/medflow/worker.py.tmp"
    echo "[MedFlow] Khong tai duoc ban moi (dung ban san co tren may)."
  fi
  python "$HOME/medflow/worker.py"
  echo "[MedFlow 24/7] Tu khoi dong lai sau 6 giay..."
  sleep 6
done
EOF
chmod +x "$HOME/medflow/start_247.sh"

# 6. Tu dong chay khi khoi dong lai dien thoai (ho tro Termux:Boot) + lenh tat "mf"
cat << 'EOF' > "$HOME/.termux/boot/medflow_247.sh"
#!/data/data/com.termux/files/usr/bin/bash
termux-wake-lock || true
bash "$HOME/medflow/start_247.sh" >> "$HOME/medflow/worker.log" 2>&1 &
EOF
chmod +x "$HOME/.termux/boot/medflow_247.sh"

if ! grep -q "alias mf=" "$HOME/.bashrc" 2>/dev/null; then
  echo 'alias mf="bash $HOME/medflow/start_247.sh"' >> "$HOME/.bashrc"
fi

echo ""
echo "========================================================================="
echo "  [HOAN TAT 100%] BAT DAU CHAY ANDROID HOME WORKER 24/7 NGAY BAY GIO!"
echo "  Meo: Bam nut Home thoat ra man hinh chinh (khong vuot tat Termux)."
echo "  Sau nay neu khoi dong lai may, mo Termux go dung 2 chu: mf -> Enter."
echo "========================================================================="
sleep 2
exec bash "$HOME/medflow/start_247.sh"
