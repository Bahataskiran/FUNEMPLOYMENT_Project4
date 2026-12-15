# Katkı Raporu — Muhammet Emin Bakırcı

- **Ad Soyad:** Muhammet Emin Bakırcı
- **Öğrenci Numarası:** `2409111037`
- **GitHub Kullanıcı Adı:** `Eminbakircii`
- **Proje Rolü:** SQLite Veritabanı Mimarisi, Alan İş Kuralları (Business Logic) ve `ntfy.sh` Bildirim Sistemi Sorumlusu

---

## 1. Sorumlu Olduğu Modüller ve Dosyalar

- `src/pipeline/storage.py` — Parquet yazımı (`pyarrow`, `index=False`), 5 tablolu SQLite veritabanı (`data/processed/indie_games.db`) ve `pipeline_meta.json` yönetimi
- `src/analytics/business_rules.py` — Indie fiyatlandırma öneri motoru, tür doygunluğu derecelendirmesi, değer analizi ve girdi/yol doğrulama kuralları
- `src/notifications/notifier.py` — Canlı `ntfy.sh` push bildirim gönderimi ve SQLite `alert_history` kalıcılığı

--- 

## 2. Teknik Katkılar ve Uygulanan İşlemler

1. **Parquet ve İlişkisel SQLite Depolama Katmanı (`src/pipeline/storage.py`):**
   - `save_parquet()` ile temizlenmiş `144,979 × 78` tabloyu `engine="pyarrow", index=False, compression="snappy"` ayarlarıyla `data/processed/indie_games.parquet` (`19.96 MiB`) olarak kaydetti ve `app_id` sütununun `string` tipini korudu.
   - `build_game_genres_table()` fonksiyonunda virgülle ayrılmış türleri vektörel `.str.split(",").explode()` ile normalleştirerek `417,913` satırlık `game_genres` ilişki tablosunu üretti.
   - `save_sqlite()` içinde 5 zorunlu SQLite tablosunu (`games`, `game_genres`, `quarantine_records`, `cleaning_audit_log`, `alert_history`) `app_id TEXT` şeması ve 5 performans indeksiyle (`idx_games_app_id`, `idx_games_indie_price`, `idx_game_genres_genre`, `idx_game_genres_app_id`, `idx_quarantine_reason`) oluşturdu; yeniden çalıştırmalarda mevcut `alert_history` geçmişini korudu.
   - `save_metadata()` ile ham istatistikleri, `assert` durumlarını ve dosya boyutlarını `data/processed/pipeline_meta.json` dosyasına yazdı.
2. **Merkezi İş Kuralları ve Karar Motoru (`src/analytics/business_rules.py`):**
   - `recommend_indie_pricing()` ile hedef tür ve oynanış süresine (`target_hours`) göre `±%50` süre bandındaki emsal Indie oyunlardan medyan fiyat, IQR (`Q25–Q75`) ve medyan `$/saat` değerini hesaplayıp psikolojik Steam fiyat basamaklarına (`$4.99`, `$9.99`, `$14.99`, `$19.99` vb.) oturtan `snap_to_psychological_price()` kuralını geliştirdi.
   - `evaluate_genre_saturation_decision()` ile seçili tür ve opsiyonel başlangıç tarihine (`--since YYYY-AA-GG`) göre paydalı hit başarı oranını (`>= 1000` inceleme ve `>= %80` olumlu), yüksek memnuniyetli rakipleri (`>= 500` inceleme ve `>= %85` olumlu) ve 4 kademeli doygunluk derecesini (`Düşük / Orta / Yüksek / Aşırı Doygun`) hesaplayan iş kuralını yazdı.
   - `validate_safe_path()`, `validate_positive_number()`, `validate_positive_int()` ve `validate_iso_date()` doğrulayıcılarını tanımladı.
3. **Gerçek Bildirim Kanalı ve Hata Toleransı (`src/notifications/notifier.py`):**
   - `evaluate_and_send_alert()` fonksiyonuyla seçili türdeki yüksek memnuniyetli rakipleri ve doygunluk eşiği aşımını analiz ederek `https://ntfy.sh/<topic>` adresine UTF-8 `POST` bildirimi (`Title`, `Priority`, `Tags` başlıklarıyla) gönderdi.
   - İnternet kesintisi veya servis hatasında (`requests.RequestException`) programın çökmesini engelleyip sonucu ve hata özetini `_log_alert_to_sqlite()` ile `alert_history` tablosuna kaydetti; `fetch_alert_history()` ile geçmişi dashboard'a bağladı.

---

## 3. Test ve Doğrulama Katkıları

- `tests/test_pipeline.py` içindeki `test_sqlite_five_tables_and_id_type` (5 tablo varlığı, `games.app_id` tipinin `TEXT` olması, `game_genres > games` satır kontrolü) ve `test_notifier_evaluates_and_logs_to_sqlite` (mock `requests.post` + SQLite `alert_history` yazım doğrulaması) testlerini kurguladı.
- İş kuralları fonksiyonlarının hem `src/cli.py` hem `app.py` içinde tutarlı sonuç ürettiğini doğruladı.
