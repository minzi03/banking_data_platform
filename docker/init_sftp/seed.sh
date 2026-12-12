#!/bin/sh
# =============================================================================
# SFTP landing zone seed — chép file mẫu POS/settlement vào thư mục upload.
# =============================================================================
# atmoz/sftp không chạy script này tự động; đây là tiện ích cho dev: chạy tay
# sau khi stack lên để bơm file mẫu vào landing zone (đúng ngày nghiệp vụ).
#
#   docker exec banking-sftp sh /etc/sftp/seed/seed.sh
#
# Trong môi trường thật, file settlement do pipeline đối soát của ngân hàng thả
# vào — script này chỉ mô phỏng bước đó.
set -e

DEST=/home/sftp_user/upload
SRC=/etc/sftp/seed

mkdir -p "$DEST"

# Ngày nghiệp vụ lấy từ tham số (mặc định 2025-12-31 → 20251231).
COB_COMPACT="${1:-20251231}"

case "$COB_COMPACT" in
  [0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]) ;;
  *) echo "Expected YYYYMMDD" >&2; exit 1 ;;
esac
ISO_DATE=$(echo "$COB_COMPACT" | awk '{print substr($0,1,4) "-" substr($0,5,2) "-" substr($0,7,2)}')
COB_DATE=$(date -d "$ISO_DATE" +%F)
[ "$(echo "$COB_DATE" | tr -d -)" = "$COB_COMPACT" ] || exit 1
awk -F, -v OFS=, -v day="$COB_DATE" 'NR > 1 { $3 = day } 1' "$SRC/pos_settlement_sample.csv" > "$DEST/pos_settlement_${COB_COMPACT}.csv"
echo "Đã đặt file settlement vào $DEST/pos_settlement_${COB_COMPACT}.csv"
ls -l "$DEST"
