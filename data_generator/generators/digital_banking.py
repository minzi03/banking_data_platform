"""Digital Banking Generator — 5 tables.

Generates realistic data for device, location, online transaction, support
 tickets, and MCC codes.
"""

from __future__ import annotations

import random
import uuid
from collections import Counter
from datetime import datetime, timedelta

from .amounts import amount_sampler
from .timeline import business_to_utc, shift

# merchant_category của merchant → MCC. Mọi mã phải có trong mcc_code.codes của
# seed_config (tests/data_generator/test_mcc_code_uniqueness.py kiểm).
MERCHANT_CATEGORY_MCC = {
    "Grocery & Supermarket": ["5411", "5499"],
    "Food & Beverage": ["5812", "5814"],
    "Travel & Hospitality": ["4511", "7512", "4121", "7011"],
    "Electronics": ["5732", "5999"],
    "Healthcare & Pharmacy": ["5912", "8011", "8041", "8062"],
    "Education": ["8299"],
    "Entertainment": ["7832", "7996", "7995"],
    "Utilities & Bill Payment": ["4814", "4899"],
    "Fashion & Apparel": ["5691", "5651"],
    "Telecom": ["4814"],
    "Insurance": ["6300"],
}


OS_OPTIONS = ["iOS", "Android", "Windows", "macOS", "Linux"]
MERCHANT_NAMES = [
    "VinMart",
    "Circle K",
    "Highlands Coffee",
    "The Coffee House",
    "Shopee",
    "Lazada",
    "Tiki",
    "Grab",
    "Be Group",
    "VietJet Air",
    "Bamboo Airways",
    "Vietnam Airlines",
    "FPT Shop",
    "Thế Giới Di Động",
    "CellphoneS",
    "VinFast",
    "McDonald's",
    "KFC",
    "Pizza Hut",
    "CGV Cinema",
    "Vinmec Hospital",
    "Dien May Xanh",
    "PNJ",
    "Nike Store",
    "Adidas Store",
    "Nha Sach Fahasa",
    "Song Hong Books",
    "The Gioi Di Dong",
    "Phong Vu",
    "An Phat",
    "Hoang Ha Mobile",
    "Co.opmart",
    "Big C",
    "Lotte Mart",
    "AEON Mall",
    "Starbucks",
    "Gong Cha",
    "Tocotoco",
    "Highlands Coffee",
    "Uber Eats",
    "Shopee Food",
    "Grab Food",
    "Baemin",
]
CITIES = [
    "Hanoi",
    "HCM",
    "Da Nang",
    "Hai Phong",
    "Can Tho",
    "Bien Hoa",
    "Nha Trang",
    "Vung Tau",
    "Hue",
    "Quy Nhon",
]
ISSUE_TYPES = ["TRANSACTION_DISPUTE", "ACCOUNT_ACCESS", "CARD_BLOCK", "GENERAL_INQUIRY", "FEEDBACK"]
ISSUE_SUBJECTS = {
    "TRANSACTION_DISPUTE": [
        "Wrong amount charged",
        "Duplicate charge",
        "Unauthorized transaction",
        "Refund not received",
    ],
    "ACCOUNT_ACCESS": ["Cannot login", "Forgot password", "Account locked", "OTP not received"],
    "CARD_BLOCK": ["Card stolen", "Card lost", "Suspicious activity", "Fraud alert"],
    "GENERAL_INQUIRY": ["Balance inquiry", "Statement request", "Fee schedule", "Interest rate"],
    "FEEDBACK": ["Service quality", "App experience", "Branch feedback", "Staff feedback"],
}


def generate_devices(count: int, config: dict, customer_ids: list[int]) -> list[tuple]:
    """Generate device data."""
    rows = []
    type_dist = config.get("type_distribution", {"MOBILE": 0.65, "TABLET": 0.15, "DESKTOP": 0.20})
    os_options = config.get("os_options", OS_OPTIONS)
    trusted_rate = config.get("trusted_rate", 0.40)

    device_types = list(type_dist.keys())
    dt_weights = list(type_dist.values())

    os_map = {"MOBILE": ["iOS", "Android"], "TABLET": ["iOS", "Android"], "DESKTOP": ["Windows", "macOS", "Linux"]}

    for i in range(1, count + 1):
        cust_id = random.choice(customer_ids)
        device_type = random.choices(device_types, weights=dt_weights)[0]
        os_list = os_map.get(device_type, os_options)
        operating_system = random.choice(os_list)
        fingerprint = str(uuid.uuid4())[:16]
        ip = f"{random.randint(1, 223)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"
        is_trusted = 1 if random.random() < trusted_rate else 0
        first_seen = _random_datetime(shift("2022-01-01"), shift("2024-12-31"))
        last_seen = _random_datetime(first_seen.strftime("%Y-%m-%d"), shift("2026-08-01"))

        rows.append(
            (
                i,
                cust_id,
                device_type,
                fingerprint,
                operating_system,
                ip,
                is_trusted,
                first_seen,
                last_seen,
                datetime.now(),
            )
        )
    return rows


def generate_locations(count: int, config: dict) -> list[tuple]:
    """Generate merchant location data."""
    rows = []
    cities = config.get("cities", CITIES)
    high_risk_rate = config.get("high_risk_rate", 0.05)
    merchant_cats = config.get("merchant_categories", ["grocery", "restaurant", "travel"])

    for i in range(1, count + 1):
        city = random.choice(cities)
        merchant = random.choice(MERCHANT_NAMES)
        cat = random.choice(merchant_cats)
        is_high_risk = 1 if random.random() < high_risk_rate else 0

        # Approximate coordinates for Vietnamese cities
        lat_base = {
            "Hanoi": 21.0,
            "HCM": 10.8,
            "Da Nang": 16.0,
            "Hai Phong": 20.8,
            "Can Tho": 10.0,
            "Bien Hoa": 10.9,
            "Nha Trang": 12.2,
            "Vung Tau": 10.3,
            "Hue": 16.5,
            "Quy Nhon": 13.8,
        }.get(city, 10.8)
        lon_base = {
            "Hanoi": 105.8,
            "HCM": 106.7,
            "Da Nang": 108.2,
            "Hai Phong": 106.7,
            "Can Tho": 105.8,
            "Bien Hoa": 106.8,
            "Nha Trang": 109.2,
            "Vung Tau": 107.1,
            "Hue": 107.6,
            "Quy Nhon": 109.2,
        }.get(city, 106.7)

        rows.append(
            (
                i,
                merchant,
                cat,
                city,
                city,  # state = city for Vietnam
                round(lat_base + random.uniform(-0.1, 0.1), 7),
                round(lon_base + random.uniform(-0.1, 0.1), 7),
                is_high_risk,
                datetime.now(),
            )
        )
    return rows


def generate_online_transactions(
    count: int,
    config: dict,
    customer_ids: list[int],
    device_ids: list[int],
    location_ids: list[int],
    high_risk_location_ids: list[int] | None = None,
    start_id: int = 1,
    merchant_ids: list[int] | None = None,
) -> list[tuple]:
    """
    Generate online transaction data with seasonal patterns and enriched fraud.

    Args:
        high_risk_location_ids: List of location_ids where is_high_risk_area=1
                                for correlating fraud with high-risk areas
        merchant_ids: List of merchant_id cho giao dịch thanh toán QR/POS. Chỉ một
                      phần giao dịch (merchant_payment_rate) đi qua merchant; phần
                      còn lại merchant_id/payment_channel = NULL. Nếu None → tất
                      cả giao dịch không qua merchant (giữ hành vi cũ).
    """
    merchant_payment_rate = config.get("merchant_payment_rate", 0.45)
    refund_rate = config.get("refund_rate", 0.012)
    qr_share = config.get("qr_share", 0.65)  # trong nhóm merchant payment: QR vs POS
    rows = []
    type_dist = config.get("type_distribution", {})
    channel_dist = config.get("channel_distribution", {})
    status_dist = config.get("status_distribution", {})
    fraud_rate = config.get("fraud_rate", 0.008)
    amount_range = config.get("amount_range", [10000, 100000000])
    sample_amount = amount_sampler(
        config,
        {"median": 1_000_000, "p99": 50_000_000, "min": amount_range[0], "max": amount_range[1]},
    )

    txn_types = list(type_dist.keys())
    txn_weights = list(type_dist.values())
    channels = list(channel_dist.keys())
    ch_weights = list(channel_dist.values())
    statuses = list(status_dist.keys())
    s_weights = list(status_dist.values())

    # fraud_reason phải khớp ĐÚNG điều kiện generator đã mô phỏng, không hơn
    # (ROADMAP 2.4). Chỉ hai điều kiện được mô phỏng: đổi sang location rủi ro
    # cao, và đẩy amount lên vùng cao. Nên chỉ có bốn nhãn:
    #
    #   HIGH_AMOUNT                    chỉ amount bị đẩy lên
    #   UNUSUAL_LOCATION               chỉ location bị đổi
    #   HIGH_AMOUNT+UNUSUAL_LOCATION   cả hai
    #   UNSPECIFIED                    fraud không qua điều kiện nào
    #
    # Trước đây fraud không kích hoạt điều kiện nào (~39%) nhận một nhãn mô tả
    # chọn ngẫu nhiên — "Unusual location", "Amount exceeds limit",
    # "Velocity check failed"… — tức gán nguyên nhân KHÔNG hề xảy ra. Đo trên
    # 20.000 dòng: "Unusual location" chỉ 5,8% ở location rủi ro cao (tỷ lệ
    # nền 5%). Và khi cả hai điều kiện cùng kích hoạt, chọn ngẫu nhiên MỘT nhãn
    # làm 25,5% dòng UNUSUAL_LOCATION mang amount đã bị đẩy lên. Cả hai làm
    # `GROUP BY fraud_reason` không còn kiểm chứng được gì.

    for i in range(start_id, start_id + count):  # start_id: sinh theo khối
        cust_id = random.choice(customer_ids)
        device_id = random.choice(device_ids) if device_ids else None
        location_id = random.choice(location_ids) if location_ids else None
        txn_type = random.choices(txn_types, weights=txn_weights)[0]
        channel = random.choices(channels, weights=ch_weights)[0]
        status = random.choices(statuses, weights=s_weights)[0]
        amount = sample_amount()

        # Fraud logic: 0.8% base rate, but higher if high-risk location
        is_fraud = 0
        fraud_reason = None
        if random.random() < fraud_rate:
            is_fraud = 1
            triggered_reasons = []
            # Correlate fraud with high-risk locations
            if high_risk_location_ids and random.random() < 0.35:
                location_id = random.choice(high_risk_location_ids)
                triggered_reasons.append("UNUSUAL_LOCATION")
            # Fraud tends to be higher amounts
            if random.random() < 0.4:
                amount = round(random.uniform(amount_range[1] * 0.6, amount_range[1]), 2)
                triggered_reasons.append("HIGH_AMOUNT")
            fraud_reason = "+".join(sorted(triggered_reasons)) or "UNSPECIFIED"

        # Use seasonal datetime
        txn_date = _random_datetime_seasonal(shift("2025-06-01"), shift("2026-08-01"))

        # Merchant QR/POS payment: chỉ một phần giao dịch đi qua merchant. Chỉ
        # giao dịch QR/POS mới có merchant; phần còn lại (chuyển khoản, rút tiền)
        # merchant_id/payment_channel = NULL. Refund chỉ xảy ra trên giao dịch
        # thành công qua merchant.
        merchant_id = None
        payment_channel = None
        refund_flag = 0
        if merchant_ids and random.random() < merchant_payment_rate:
            merchant_id = random.choice(merchant_ids)
            payment_channel = "QR" if random.random() < qr_share else "POS"
            if status == "SUCCESS" and random.random() < refund_rate:
                refund_flag = 1

        rows.append(
            (
                i,
                None,  # account_id (nullable)
                device_id,
                location_id,
                cust_id,
                txn_type,
                channel,
                amount,
                "VND",
                is_fraud,
                fraud_reason,
                status,
                merchant_id,
                payment_channel,
                refund_flag,
                txn_date,
                txn_date,  # created_ts
                datetime.now(),
            )
        )

        if i % 100000 == 0:
            print(f"    ... {i:,}/{count:,} online transactions generated")
    return rows


def generate_support_tickets(count: int, config: dict, customer_ids: list[int]) -> list[tuple]:
    """Generate support ticket data."""
    rows = []
    issue_types = config.get("issue_types", ISSUE_TYPES)
    priority_dist = config.get("priority_distribution", {})
    status_dist = config.get("status_distribution", {})
    satisfaction_range = config.get("satisfaction_range", [1, 5])

    priorities = list(priority_dist.keys())
    p_weights = list(priority_dist.values())
    statuses = list(status_dist.keys())
    s_weights = list(status_dist.values())

    for i in range(1, count + 1):
        cust_id = random.choice(customer_ids)
        issue = random.choice(issue_types)
        priority = random.choices(priorities, weights=p_weights)[0]
        status = random.choices(statuses, weights=s_weights)[0]
        date_opened = _random_datetime(shift("2024-08-01"), shift("2026-08-01"))
        date_resolved = None
        resolution_hrs = None
        satisfaction = None

        if status in ("RESOLVED", "CLOSED"):
            resolution_hrs = round(random.uniform(0.5, 72.0), 2)
            date_resolved = date_opened + timedelta(hours=resolution_hrs)
            satisfaction = random.randint(satisfaction_range[0], satisfaction_range[1])
        elif status == "IN_PROGRESS":
            resolution_hrs = round(random.uniform(0.1, 24.0), 2)

        rows.append(
            (
                i,
                cust_id,
                issue,
                priority,
                status,
                date_opened,
                date_resolved,
                resolution_hrs,
                satisfaction,
                datetime.now(),
            )
        )
    return rows


def generate_mcc_codes(config: dict) -> list[tuple]:
    """
    Sinh bảng MCC: ĐÚNG các mã khai trong seed_config, không độn thêm.

    Bản trước độn cho đủ 109 dòng bằng số ngẫu nhiên 1000–9999 gắn mô tả bốc
    ngẫu nhiên ("Hotel", "Airline"…): 81/109 mã không tồn tại, và giao dịch thẻ
    rơi vào nhánh "MCC bất kỳ" nhận luôn mã giả. Số dòng giờ là số mã thật.

    mcc_code là PRIMARY KEY, nên mã trùng trong config là lỗi cấu hình — báo ngay
    ở đây thay vì để seed chết ở Postgres với `duplicate key … pk_mcc_code`.
    """
    codes = config.get("codes", [])
    counts = Counter(c["mcc"] for c in codes)
    duplicates = sorted(code for code, n in counts.items() if n > 1)
    if duplicates:
        raise ValueError(f"mcc_code trùng trong seed_config: {duplicates}")

    return [(c["mcc"], c["desc"], c["group"], c["risk"], datetime.now()) for c in codes]


def generate_merchants(count: int, config: dict, mcc_codes: list[str], cities: list[str] | None = None) -> list[tuple]:
    """
    Generate merchant directory data.

    Inspired by Data12 (Indian Banking) merchants table.
    Links merchants to MCC codes and geographic locations.
    """
    if cities is None:
        cities = [
            "Hanoi",
            "HCM",
            "Da Nang",
            "Hai Phong",
            "Can Tho",
            "Bien Hoa",
            "Nha Trang",
            "Vung Tau",
            "Hue",
            "Quy Nhon",
        ]

    merchant_categories = [
        "Fashion & Apparel",
        "Grocery & Supermarket",
        "Healthcare & Pharmacy",
        "Financial Services",
        "Insurance",
        "Home & Furniture",
        "Utilities & Bill Payment",
        "Telecom",
        "Food & Beverage",
        "Travel & Hospitality",
        "Education",
        "Entertainment",
        "Automotive",
        "Electronics",
        "Beauty & Personal Care",
    ]

    # Risk category: gambling and financial services are higher risk
    risk_map = {
        "Financial Services": "MEDIUM",
        "Insurance": "MEDIUM",
        "Automotive": "LOW",
        "Electronics": "LOW",
    }

    rows = []
    used_names = set()

    for i in range(1, count + 1):
        cat = random.choice(merchant_categories)

        # Tên merchant duy nhất. Trước đây khi trùng chỉ đổi chữ A–E mà giữ nguyên
        # cặp (tên gốc, hậu tố): cặp đã dùng hết 6 biến thể thì `while` không bao
        # giờ thoát. 2.000 merchant trên sức chứa 2.322 tên — seed đầy đủ treo ở
        # đây (2026-09-27); CI seed 1% (20 merchant) không bao giờ chạm tới.
        # Giờ bốc lại CẢ cặp, và sau 50 lần vẫn trùng thì gắn số thứ tự.
        for _ in range(50):
            name_prefix = random.choice(MERCHANT_NAMES)
            suffix = random.choice(
                ["", " Corp", " LLC", " JSC", " Co", " Vietnam", " Trading", " Services", " Express"]
            )
            name = f"{name_prefix}{random.choice(['', ' A', ' B', ' C', ' D', ' E'])}{suffix}"
            if name not in used_names:
                break
        else:
            name = f"{name_prefix}{suffix} #{i}"
        used_names.add(name)

        city = random.choice(cities)
        risk = risk_map.get(cat, random.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.70, 0.20, 0.10])[0])

        # Link to MCC code
        mcc = None
        if mcc_codes:
            cat_mcns = MERCHANT_CATEGORY_MCC.get(cat, [])
            mcc = random.choice(cat_mcns) if cat_mcns else random.choice(mcc_codes)

        rows.append(
            (
                i,
                name,
                cat,
                mcc,
                city,
                city,  # state = city for Vietnam
                risk,
                1 if random.random() < 0.95 else 0,  # 95% active
                datetime.now(),
            )
        )

    return rows


def generate_stores(count: int, config: dict, merchant_ids: list[int], cities: list[str] | None = None) -> list[tuple]:
    """
    Sinh danh bạ CỬA HÀNG (store) — khoá new2 §2.2.

    Đề bài yêu cầu *"Lịch sử thay đổi (SCD2) của merchant VÀ CỬA HÀNG"*. Một
    merchant (chuỗi, hộ kinh doanh) có thể có nhiều điểm bán; báo cáo "doanh thu
    theo merchant VÀ cửa hàng" trong đề bài chính là cấp store.

    Mỗi store thuộc đúng một merchant. Phần lớn merchant có 1 store; một số
    chuỗi có 2–5. Store mang `district` — cấp địa bàn "quận" mà nguồn merchant
    không có.
    """
    if cities is None:
        cities = [
            "Hanoi",
            "HCM",
            "Da Nang",
            "Hai Phong",
            "Can Tho",
            "Bien Hoa",
            "Nha Trang",
            "Vung Tau",
            "Hue",
            "Quy Nhon",
        ]

    districts_by_city = {
        "Hanoi": ["Ba Dinh", "Hoan Kiem", "Cau Giay", "Dong Da", "Hai Ba Trung"],
        "HCM": ["District 1", "District 3", "District 7", "Binh Thanh", "Tan Binh"],
        "Da Nang": ["Hai Chau", "Thanh Khe", "Son Tra", "Ngu Hanh Son"],
        "Hai Phong": ["Hong Bang", "Le Chan", "Ngo Quyen"],
        "Can Tho": ["Ninh Kieu", "Binh Thuy", "Cai Rang"],
        "Bien Hoa": ["Bien Hoa Center", "Long Binh", "Tam Hiep"],
        "Nha Trang": ["Nha Trang Center", "Vinh Hoa", "Loc Tho"],
        "Vung Tau": ["Vung Tau Center", "Thang Tam", "Rach Dua"],
        "Hue": ["Hue Center", "Phu Hoi", "Vinh Ninh"],
        "Quy Nhon": ["Quy Nhon Center", "Hai Cang", "Ngo May"],
    }

    store_types = ["FLAGSHIP", "STANDARD", "KIOSK", "OUTLET"]
    streets = ["Nguyen Trai", "Le Loi", "Tran Hung Dao", "Hai Ba Trung", "Pham Van Dong"]

    rows = []
    store_id = 0

    for merchant_id in merchant_ids:
        if len(rows) >= count:
            break

        # Phần lớn merchant 1 điểm bán; số ít chuỗi có nhiều cửa hàng.
        n_stores = random.choices([1, 2, 3, 4, 5], weights=[0.80, 0.10, 0.05, 0.03, 0.02])[0]
        home_city = random.choice(cities)

        for seq in range(n_stores):
            if len(rows) >= count:
                break
            store_id += 1
            store_city = home_city if seq == 0 else random.choice(cities)
            districts = districts_by_city.get(store_city, ["Central"])
            stype = "FLAGSHIP" if (seq == 0 and n_stores >= 3) else random.choice(store_types)

            rows.append(
                (
                    store_id,
                    merchant_id,
                    f"Store #{store_id} - {store_city}",
                    stype,
                    f"{random.randint(1, 300)} {random.choice(streets)}",
                    store_city,
                    districts[seq % len(districts)],
                    1 if random.random() < 0.93 else 0,  # 93% đang hoạt động
                    datetime.now(),
                )
            )

    return rows


# ── Helpers ──────────────────────────────────────────────────────────────────


def _random_datetime(start_str: str, end_str: str) -> datetime:
    start = datetime.strptime(start_str, "%Y-%m-%d")
    end = datetime.strptime(end_str, "%Y-%m-%d")
    delta = (end - start).total_seconds()
    if delta <= 0:
        return start
    return start + timedelta(seconds=random.randint(0, int(delta)))


def _random_datetime_seasonal(start_str: str, end_str: str) -> datetime:
    """Generate datetime with realistic banking hour/day-of-week patterns."""
    start = datetime.strptime(start_str, "%Y-%m-%d")
    end = datetime.strptime(end_str, "%Y-%m-%d")
    delta_days = (end - start).days
    if delta_days <= 0:
        return start

    dt = start + timedelta(days=random.randint(0, delta_days))
    weekday = dt.weekday()

    day_roll = random.random()
    if day_roll < 0.65:
        if weekday >= 5:
            shift = random.choice([-(weekday - 4), (7 - weekday)])
            dt = dt + timedelta(days=shift)
    elif day_roll < 0.85:
        while dt.weekday() != 5:
            dt = dt + timedelta(days=1)
    else:
        while dt.weekday() != 6:
            dt = dt + timedelta(days=1)

    # Dời sang thứ Bảy / Chủ nhật / thứ Hai chỉ đi TỚI, nên có thể vượt `end` tới
    # 6 ngày. Khi `end` là cob_dt (timeline) thì đó là giao dịch trong tương lai.
    # Lùi đúng một tuần: giữ thứ trong tuần, không vượt mốc.
    if dt > end:
        dt -= timedelta(days=7)

    hour_weights = {
        0: 0.01,
        1: 0.005,
        2: 0.005,
        3: 0.005,
        4: 0.005,
        5: 0.01,
        6: 0.02,
        7: 0.04,
        8: 0.08,
        9: 0.12,
        10: 0.14,
        11: 0.10,
        12: 0.06,
        13: 0.05,
        14: 0.06,
        15: 0.05,
        16: 0.04,
        17: 0.03,
        18: 0.04,
        19: 0.06,
        20: 0.05,
        21: 0.03,
        22: 0.01,
        23: 0.005,
    }
    hours = list(hour_weights.keys())
    h_weights = list(hour_weights.values())
    hour = random.choices(hours, weights=h_weights)[0]

    result = dt.replace(hour=hour, minute=random.randint(0, 59), second=random.randint(0, 59))
    # `result` là giờ đồng hồ Việt Nam; timestamp lưu ở UTC (ADR-0004). Đổi ở
    # đây. Vì dt <= end, instant muộn nhất là 23:59:59 giờ VN ngày `end`
    # (= 16:59:59 UTC) — không cần kẹp thêm như khi giờ VN bị ghi như UTC.
    return business_to_utc(result)
