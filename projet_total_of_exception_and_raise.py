# Mini Project xu ly cac ngoai le va chu dong nem loi
# === DỮ LIỆU KIỂM THỬ ===
BATCH_NORMAL = [
    "tx_001 | mch_a | 1000.0 | usd | 0.02",   # Hợp lệ -> net_amount = 980.0
    "TX_002|MCH_B|500000|VND|0.05",           # Hợp lệ -> net_amount = 475000.0
    "TX_003|MCH_C|200.0|JPY|0.01",            # BusinessPolicyError (JPY chưa hỗ trợ -> sẽ được vá ở Replay)
    "TX_004|MCH_D|not_a_number|USD|0.02",     # SchemaFormatError (__cause__ = ValueError)
]

BATCH_CRITICAL = [
    "TX_101|MCH_A|300|USD|0.01",              # Hợp lệ
    "TX_102|MCH_B|-50|USD|0.01",              # BusinessPolicyError (amount <= 0)
    "TX_103|MCH_C|100",                       # SchemaFormatError (thiếu cột)
    None,                                     # SchemaFormatError (không phải str)
]

CURRENCY_PATCH_MAP = {"JPY": "USD", "EUR": "USD"}

# Dinh nghia 4 lop ngoai le
class PaymentPipelineError(Exception):
    pass

class SchemaFormatError(PaymentPipelineError):
    pass

class BusinessPolicyError(PaymentPipelineError):
    pass

class BatchAbortError(PaymentPipelineError):  # Loi vuot nguong
    pass


# Ham xu ly tung dong
def parse_and_validate_payments(raw_line):
    # Kiem tra dong co phai la 1 chuoi khong
    if not isinstance(raw_line, str):
        raise SchemaFormatError("Raw record must be a string")

    parts = raw_line.strip().split('|')

    # Kiem tra xem co du 5 phan khong
    if len(parts) != 5:
        raise SchemaFormatError(f"Expected 5 fields, got {len(parts)}")

    # Neu raw record du 5 phan thi tien hanh gan cac gia tri string 
    tx_id = parts[0].strip().upper()
    merchant_id = parts[1].strip().upper()
    currency = parts[3].strip().upper()

    # Neu gia tri tx_id va merchant_id bi rong thi gan loi
    if not tx_id or not merchant_id:
        raise SchemaFormatError("Missing tx_id or merchant_id")

    # Gan cac gia tri tinh toan (int, float..)
    try:
        amount = float(parts[2])
        fee_rate = float(parts[4])
    except (TypeError, ValueError, IndexError) as e:
        raise SchemaFormatError(f"Invalid numeric field in {tx_id}") from e

    # Kiem tra cac quy tac nghiep vu
    if currency not in {"VND", "USD"}:
        raise BusinessPolicyError(f"Unsupported currency: {currency}")

    if amount <= 0 or fee_rate < 0 or fee_rate >= 1:
        raise BusinessPolicyError(f"Invalid amount or fee rate for {tx_id}")

    # tinh net_amount
    net_amount = round(amount * (1 - fee_rate), 2)

    # Tra ve ket qua
    return {
        "tx_id": tx_id,
        "merchant_id": merchant_id,
        "amount": amount,
        "currency": currency,
        "net_amount": net_amount
    }


# Ham ghi cac lai record bi loi
def build_dlq_envolope(raw_line, exc, stage, failed_at, retry_count=0):
    # ghi ra nguyen nhan goc
    root_cause = type(exc.__cause__).__name__ if exc.__cause__ else None
    return {
        "raw_data": raw_line,
        "error_type": type(exc).__name__,
        "error_massage": str(exc),
        "root_cause": root_cause,
        "stage": stage,
        "failed_at": failed_at,
        "retry_count": retry_count
    }


# Ham dieu phoi lo
def run_payment_patch(raw_lines, batch_state, max_error_ratio=0.5, run_ts="2025-12-10T23:59:00Z"):
    # Tao cac gia tri de luu 
    clean_records = []
    dlq_records = []
    error_stats = {}

    # Neu raw_lines khong ton tai tra ve cac tap rong
    if not raw_lines:
        return (clean_records, dlq_records, error_stats)
    
    try:
        batch_state['is_running'] = True
        batch_state['status'] = "RUNNING"

        for line in raw_lines:
            try:
                clean_records.append(parse_and_validate_payments(line))
            except (SchemaFormatError, BusinessPolicyError) as e:
                dlq_records.append(build_dlq_envolope(line, e, stage="INGEST_PAYMENT", failed_at=run_ts))
                error_stats[type(e).__name__] = error_stats.get(type(e).__name__, 0) + 1

        if (len(dlq_records) / len(raw_lines)) > max_error_ratio:
            raise BatchAbortError(f"DLQ ratio exceeded: {len(dlq_records) / len(raw_lines)}")
    except BatchAbortError as e:
        batch_state['status'] = "ABORTED"
        raise
    else:
        batch_state['status'] = "SUCCESS"
    finally:
        batch_state['is_running'] = False
        batch_state['batches_processed'] = batch_state.get('batches_processed', 0) + 1

    return (clean_records, dlq_records, error_stats)


# Ham tai xu ly record loi
def replay_dlq_records(dlq_records, currency_patch_map, replay_ts="2026-12-11T00:15:00Z"):
    recovered_records = []
    remaining_dlq = []

    for entry in dlq_records:
        raw = entry.get("raw_data")

        try:
            patched_line = raw
            if isinstance(raw, str):
                parts = raw.strip().split('|')

            # Kiem tra fields va ma tien te
                if len(parts) == 5 and parts[3].strip().upper() in currency_patch_map:
                    patched_parts = list(parts)

                    # Gan lai currency moi
                    patched_parts[3] = currency_patch_map[patched_parts[3].strip().upper()]

                    # Noi lai chuoi sau khi them currency moi
                    patched_line = "|".join(patched_parts)
            
            recovered_records.append(parse_and_validate_payments(patched_line))


        except (SchemaFormatError, BusinessPolicyError) as e:
            next_retry = entry.get("retry_count", 0) + 1
            remaining_dlq.append(build_dlq_envolope(raw, e, stage="REPLAY_PAYMENT", failed_at=replay_ts, retry_count=next_retry))

    # Tra ve ket qua
    return (recovered_records, remaining_dlq)


# Ham main
def main():
    # Khởi tạo trạng thái ban đầu:
    pipeline_state = {"is_running": False, "status": "IDLE", "batches_processed": 0}

    # Chay ham run_payment_batch
    clean_records, dlq_records, error_stats = run_payment_patch(BATCH_NORMAL, pipeline_state)

    # In ket qua ra
    print("===== KET QUA CHAY BATCH_NOMAL =====\n")
    print(f"- Clean records: {clean_records}\n")
    print(f"- DLQ Records: {dlq_records}\n")
    print(f"- Error stast: {error_stats}\n")
    print(f"- Pipeline state sau khi chay: {pipeline_state}")

    # Chay lai cac records dlq sau khi mapping vao currency moi
    recovered_records, remaining_dlq = replay_dlq_records(dlq_records, CURRENCY_PATCH_MAP)
    print("===== KET QUA CHAY SAU KHI REPLAY DLQ RECORDS =====\n")
    print(f"- Cac giao dich khoi phuc thanh cong: {recovered_records}\n")
    print(f"- Cac giao dich van khong khoi phuc duoc sau lan thu thu 1: {remaining_dlq}")

    # Chay BATCH_CRITICAL
    print("===== KET QUA CHAY BATCH_CRITICAL =====\n")
    try:
        clean_records, dlq_records, error_stats = run_payment_patch(BATCH_CRITICAL, pipeline_state)
        print(f"- Clean records: {clean_records}\n")
        print(f"- DLQ Records: {dlq_records}\n")
        print(f"- Error stast: {error_stats}\n")
        print(f"- Pipeline state sau khi chay: {pipeline_state}")        
    except BatchAbortError as e:
        print(f"Xay ra loi: {e}")
if __name__ == "__main__":
    main()
