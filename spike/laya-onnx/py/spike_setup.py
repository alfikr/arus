"""Shared setup: offline Laya checkpoint, spike-local ONNX deps, and the context-selector question."""
import glob
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPIKE = os.path.dirname(HERE)
OUT = os.path.join(SPIKE, "out")

# The checkpoint was downloaded into the user's laya-env before this spike; never touch the network.
LAYA_ENV = os.environ.get("LAYA_ENV", "/mnt/data/laya-env")
os.environ.setdefault("HF_HOME", os.path.join(LAYA_ENV, "hf"))
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")
# onnx / onnxruntime / onnxscript live in a spike-local dir; append so laya-env's own numpy wins.
sys.path.append(os.path.join(SPIKE, ".pydeps"))

CHECKPOINT = glob.glob(os.path.join(
    os.environ["HF_HOME"], "hub/models--convaiinnovations--laya-multilingual/snapshots/*"))[0]

# The context selector of spec §5.9: a record without a key is routed to one ML context by reading
# its free text. Five contexts, as in a bank's case-intake stream.
QUESTIONS = {
    "context": {
        "type": "choice",
        "instructions": "Which team should handle the case described in `text`?",
        "criteria": {
            "card_fraud": "unauthorised card transaction, stolen or cloned card",
            "transfer_fraud": "scam transfer, phishing, social engineering, account takeover",
            "billing": "wrong fee, double charge, interest or statement question",
            "account_change": "change address, phone, limit, close or open an account",
            "other": "none of the other teams fits",
        },
    },
}

# Indonesian and English case texts; the label is what a human would route it to.
SAMPLES = [
    ("Ada transaksi di kartu kredit saya di merchant luar negeri yang tidak pernah saya lakukan.", "card_fraud"),
    ("Kartu debit saya hilang kemarin dan sekarang ada tarik tunai 5 juta di ATM Medan.", "card_fraud"),
    ("Saya ditelepon orang mengaku petugas bank, lalu diminta kode OTP, sekarang saldo saya habis ditransfer.", "transfer_fraud"),
    ("Saya transfer 12 juta ke penjual online, barang tidak dikirim dan nomornya tidak aktif lagi.", "transfer_fraud"),
    ("Biaya administrasi bulan ini terpotong dua kali, mohon dikembalikan.", "billing"),
    ("Kenapa bunga kartu kredit saya di tagihan bulan ini lebih besar dari biasanya?", "billing"),
    ("Saya mau ganti nomor HP yang terdaftar di mobile banking.", "account_change"),
    ("Tolong naikkan limit transfer harian saya menjadi 100 juta.", "account_change"),
    ("Jam berapa kantor cabang Sudirman buka di hari Sabtu?", "other"),
    ("Someone used my card for three online purchases I did not make last night.", "card_fraud"),
    ("I clicked a link in an SMS and money was transferred out of my account.", "transfer_fraud"),
    ("I was charged the annual fee twice on my statement.", "billing"),
    ("Please update my home address on file.", "account_change"),
    ("Akun saya tiba-tiba tidak bisa login dan ada transfer keluar ke rekening yang tidak saya kenal.", "transfer_fraud"),
    ("Struk menunjukkan pembayaran gagal tapi saldo tetap terpotong.", "billing"),
    ("Saya ingin menutup rekening tabungan saya.", "account_change"),
]

# Longer texts: past the 128-token sliding-attention window and far past the export dummy's length.
_LONG = ("Selamat siang, saya nasabah sejak 2015. Tanggal 3 kemarin saya menerima SMS berisi tautan untuk "
         "memperbarui data rekening karena katanya akan diblokir. Saya klik dan mengisi nomor kartu, PIN, dan "
         "kode OTP yang masuk. Satu jam kemudian ada empat transfer keluar ke rekening bank lain dengan total "
         "47 juta rupiah. Saya sudah telepon call center tapi diminta menunggu. ")
LONG_SAMPLES = [
    (_LONG * 2, "transfer_fraud"),
    (_LONG * 5, "transfer_fraud"),
    (("Tagihan kartu kredit saya bulan ini memuat biaya keterlambatan, padahal saya membayar tepat waktu "
      "lewat autodebet tanggal 20 dan saldo cukup. ") * 6, "billing"),
]


def state(text):
    return {"text": text}
