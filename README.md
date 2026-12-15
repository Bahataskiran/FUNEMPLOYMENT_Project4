# Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi

Steam oyun kataloğu (`data/raw/games.csv`) ve HowLongToBeat oynanış süresi (`data/raw/hltb_dataset.csv`) veri setlerini **sıfır döngülü (Zero-Loop) vektörel Pandas** ile temizleyen, **Parquet + SQLite** katmanlarına aktaran, iş kuralları destekli **`argparse` CLI**, **canlı `ntfy.sh` bildirimleri** ve **4 sekmeli / Tek Sayfa Pipeline Akışı modlu Streamlit Web Dashboard** sunan uçtan uca veri mühendisliği ve karar destek projesidir.

---

## Temel Özellikler

- **18 Adımlık Zero-Loop Vektörel Temizleme Hattı (`src/pipeline/cleaner.py`):** `for` döngüsü, `.iterrows()` veya `.apply()` kullanmadan okuma sınırı koruması (`dtype="string"` + `na_values`), `.duplicated()` kopya ayrımı, oyun dışı kayıt karantinası, `Regex + .map()` fiyat/süre birim dönüşümü, liste fiyatı (`base_price`) rekonstrüksiyonu, `0 → NaN` puan/süre düzeltmesi, PC+oy öncelikli HLTB tekilleştirme ve doğrulanmış `merge(..., how="left", indicator=True, validate="many_to_one")` birleştirmesi.
- **Tam Karantina & Satır Mutabakatı (`assert`):** Hiçbir kayıt sessizce silinmez; `len(raw) == duplicate_count + len(quarantine) + len(clean)` eşitliği ve `app_id.is_unique` / `string` tipi 7 otomatik `assert` ile doğrulanır.
- **Parquet Bonusu (`src/analytics/parquet_reader.py`):** `509.65 MiB` ham CSV → `19.96 MiB` sıkıştırılmış Parquet (`%96.1` küçülme). PyArrow `columns` + `filters` seçici okumayla ham CSV'ye göre **~54x hızlanma** ve **%99.9 RAM tasarrufu**.
- **İlişkisel SQLite Deposu (`data/processed/indie_games.db`):** `games`, `game_genres` (`.explode()`), `quarantine_records`, `cleaning_audit_log` ve `alert_history` tabloları.
- **Gerçek İş Kuralları & Güvenli `argparse` CLI (`src/analytics/business_rules.py`, `src/cli.py`):** Hedef tür ve oynanış süresine göre psikolojik `.99` fiyat önerisi, 4 kademeli tür doygunluğu derecelendirmesi, path traversal (`..` / proje dışı yol) engelleme, negatif sayı/bozuk tarih doğrulaması ve sıfır Python traceback garantisi.
- **Gerçek Bildirim Kanalı (`src/notifications/notifier.py`):** Seçili Indie türünde yüksek memnuniyetli (`>= %85` olumlu ve `>= 500` inceleme) rakip ve doygunluk eşiği analizini `https://ntfy.sh/<topic>` üzerinden push bildirimi olarak gönderir ve SQLite `alert_history` tablosuna kaydeder.
- **Pipeline Web Sayfası & Karar Dashboard'u (`app.py`):** 4 sekmeli yapı + tek tıkla **"Tek Sayfa Pipeline Akışı"** modu; 5 istatistiksel grafik (Paydalı Tür Doygunluğu, 2 Panelli Ham vs. 100 Oyun Başına Kıyaslama, `Hexbin` vs. `Scatter`, `Median` vs. `Mean`, `resample("ME")` Aylık Trend), dinamik Veri Hikâyeleri, salt-okunur SQL editörü ve canlı benchmark.

---

## Proje Yapısı (Tüm Dosya ve Klasörler)

```text
Project 4/
├── .gitignore                                         # Önbellek, sanal ortam ve yerel sunum notları hariç tutma kuralları
├── README.md                                          # Proje dokümantasyonu, dosya ağacı ve doğrulanmış çalıştırma komutları
├── CLEANING_REPORT.md                                 # 18 adımlık temizlik, satır mutabakatı ve Parquet benchmark denetim raporu
├── requirements.txt                                   # Python bağımlılık listesi
├── pytest.ini                                         # Pytest test dizini ve pythonpath yapılandırması
├── app.py                                             # 4 sekmeli + Tek Sayfa Pipeline modlu Streamlit Web Dashboard
├── contributions/                                     # Ekip üyelerinin bireysel teknik katkı raporları (5 eşit iş bölümü)
│   ├── MehmetAliSaray_2509011054_MehmetAliS480.md     # Veri okuma sınırı, Steam temizlik hattı ve pipeline orkestrasyonu
│   ├── MehmetBahaTaskiran_2409011013_Bahataskiran.md  # HLTB temizlik, karantina mutabakatı, merge ve seçici Parquet katmanı
│   ├── MuhammetEminBakirci_2409111037_Eminbakircii.md # SQLite 5 tablo mimarisi, iş kuralları motoru ve ntfy.sh bildirimleri
│   ├── SinanInan_2409011034_sinaninan.md              # argparse CLI, girdi/yol güvenliği, hata yönetimi ve pytest test paketi
│   └── YunusCerkezoglu_2409011003_yunuscerkezoglu.md  # Streamlit Dashboard, 5 karar grafiği, report_gen.py ve dokümantasyon
├── data/
│   ├── raw/                                           # Ham kaynak veri setleri (değiştirilmez)
│   │   ├── games.csv                                  # Steam Games ham CSV (155,369 satır × 46 sütun)
│   │   └── hltb_dataset.csv                           # HowLongToBeat ham CSV (166,754 satır × 28 sütun, UTF-8 BOM)
│   └── processed/                                     # Boru hattı çıktıları
│       ├── indie_games.parquet                        # Temizlenmiş & birleştirilmiş sıkıştırılmış Parquet (144,979 × 78)
│       ├── indie_games.db                             # 5 tablolu ilişkisel SQLite veritabanı
│       └── pipeline_meta.json                         # Ham/temiz istatistikler, assert durumları ve tablo sayıları (app.py kullanır)
├── src/
│   ├── __init__.py                                    # Ana kaynak paketi başlatıcı
│   ├── cli.py                                         # 5 alt komutlu güvenli argparse CLI (pipeline/price-check/saturation/benchmark/alert)
│   ├── pipeline/
│   │   ├── __init__.py                                # Pipeline alt paketi başlatıcı
│   │   ├── cleaner.py                                 # 18 adımlık Zero-Loop vektörel temizleme, karantina ve assert modülü
│   │   ├── storage.py                                 # Parquet & 5 tablolu SQLite yazıcı + pipeline_meta.json üreticisi
│   │   ├── report_gen.py                              # Otomatik CLEANING_REPORT.md rapor üreticisi
│   │   └── run_pipeline.py                            # Uçtan uca boru hattı çalıştırıcısı (argparse destekli)
│   ├── analytics/
│   │   ├── __init__.py                                # Analitik alt paketi başlatıcı
│   │   ├── parquet_reader.py                          # Seçici Parquet (columns + filters) okuyucu ve CSV vs. Parquet benchmark scripti
│   │   └── business_rules.py                          # Indie fiyatlandırma önerisi, doygunluk kuralları ve girdi/yol doğrulayıcıları
│   └── notifications/
│       ├── __init__.py                                # Bildirim alt paketi başlatıcı
│       └── notifier.py                                # Canlı ntfy.sh POST bildirimi ve SQLite alert_history kaydı
└── tests/
    └── test_pipeline.py                               # Zero-Loop AST, güvenlik AST, kötü girdi CLI, Parquet, SQLite ve notifier testleri
```

---

## Kurulum

Python `3.11+` önerilir:

```bash
pip install -r requirements.txt
```

---

## Kullanım Komutları

### 1. Uçtan Uca Temizleme Boru Hattını Çalıştırma
Ham CSV dosyalarını temizler, `indie_games.parquet` + `indie_games.db` + `pipeline_meta.json` + `CLEANING_REPORT.md` çıktılarını üretir:

```bash
python src/pipeline/run_pipeline.py
```

Veya merkezi CLI üzerinden:

```bash
python src/cli.py pipeline
```

### 2. Indie Fiyatlandırma Önerisi (`business_rules.py`)
Hedef alt tür ve planlanan ana hikaye süresine göre emsal Indie oyunlardan fiyat bandı ve önerilen liste fiyatını hesaplar:

```bash
python src/cli.py price-check --genre Strategy --hours 10 --min-polled 5
```

### 3. Tür Doygunluğu ve Başarı Oranı Analizi (`business_rules.py`)
Seçili türde paydalı başarı oranını, yüksek memnuniyetli rakip adedini ve doygunluk derecesini (opsiyonel `--since` tarih filtresiyle) hesaplar:

```bash
python src/cli.py saturation --genre RPG --threshold 5000 --since 2020-01-01
```

### 4. Parquet Bonusu — Bağımsız Seçici Okuma Benchmark Scripti
Ham CSV (510 MiB), Tam Parquet ve Seçici Parquet (`columns` + `filters`) okuma sürelerini ve RAM kullanımını kıyaslar:

```bash
python src/analytics/parquet_reader.py
```

Veya CLI üzerinden:

```bash
python src/cli.py benchmark
```

### 5. Canlı `ntfy.sh` Rakip & Doygunluk Bildirimi
Seçili tür için rakip/doygunluk analizini `https://ntfy.sh/<topic>` adresine gönderir ve sonucu SQLite `alert_history` tablosuna kaydeder:

```bash
python src/cli.py alert --topic indie-karar-destek-demo --genre Strategy --threshold 5000
```

### 6. Web Dashboard'u Başlatma (4 Sekme + Tek Sayfa Pipeline Akışı)

```bash
streamlit run app.py
```

### 7. Otomatik Test Paketini Çalıştırma (`pytest`)

```bash
pytest -v
```
