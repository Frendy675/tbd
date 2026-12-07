import json
import boto3
from confluent_kafka import Consumer

s3 = boto3.client(
    "s3",
    endpoint_url="http://seaweedfs:8333",
    aws_access_key_id="admin",
    aws_secret_access_key="secret",
    region_name="us-east-1",
)
try:
    s3.create_bucket(Bucket="gold")
except Exception:
    pass

consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "kasir-konsumen-replay-v2",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["pesanan"])

total = {}
diproses = 0
output_key = "replay/total_penjualan_v2.json"

def simpan_ke_seaweedfs(data_total, jumlah_diproses, final=False):
    payload = {
        "group_id": "kasir-konsumen-replay-v2",
        "diproses": jumlah_diproses,
        "status": "final" if final else "in_progress",
        "total_per_menu": data_total,
    }
    s3.put_object(
        Bucket="gold",
        Key=output_key,
        Body=json.dumps(payload, indent=2),
    )
    label = "FINAL" if final else "CHECKPOINT"
    print(f">>> [{label}] Hasil disimpan ke SeaweedFS (s3://gold/{output_key})")

print("[CONSUMER2 - REPLAY] Memulai replay dari offset awal (group.id=kasir-konsumen-replay-v2)...")

try:
    while True:
        pesan = consumer.poll(1.0)
        if pesan is None:
            continue
        if pesan.error():
            print("Error Kafka:", pesan.error())
            continue

        pesanan = json.loads(pesan.value())
        menu = pesanan["menu"]
        total[menu] = total.get(menu, 0) + pesanan["jumlah"]
        diproses += 1

        print(
            f"[REPLAY][p={pesan.partition()} offset={pesan.offset()}] "
            f"Terima: {pesanan} -> total sekarang: {total}"
        )

        if diproses % 10 == 0:
            simpan_ke_seaweedfs(total, diproses, final=False)

except KeyboardInterrupt:
    print("\nMenghentikan consumer2.py...")
    if diproses > 0:
        simpan_ke_seaweedfs(total, diproses, final=True)
finally:
    consumer.close()