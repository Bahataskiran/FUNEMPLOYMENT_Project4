# Katkı Raporu — Sinan İnan

- **Ad Soyad:** Sinan İnan
- **Öğrenci Numarası:** `2409011034`
- **GitHub Kullanıcı Adı:** `sinaninan`
- **Proje Rolü:** `argparse` CLI Mimarisi, Girdi/Yol Güvenliği, Hata Yönetimi ve Otomatik `pytest` Test Paketi Sorumlusu

---

## 1. Sorumlu Olduğu Modüller ve Dosyalar

- `src/cli.py` — 5 alt komutlu parametrik `argparse` CLI (`pipeline`, `price-check`, `saturation`, `benchmark`, `alert`) ve traceback bastırmayan merkezi hata yakalama katmanı
- `tests/test_pipeline.py` — Uçtan uca birim, entegrasyon, güvenlik AST ve kötü girdi/CLI `pytest` test paketi
- `pytest.ini` — Pytest çalışma yolu ve test keşif yapılandırması

---

## 2. Teknik Katkılar ve Uygulanan İşlemler

1. **Gerçek `argparse` Komut Satırı Arayüzü (`src/cli.py`):**
   - `input()` tabanlı kırılgan menüler veya sabit kodlu tek sorgular yerine `argparse` + subparsers kullanan 5 gerçek alt komut geliştirdi:
     - `pipeline`: Özel ham CSV / çıktı Parquet / SQLite / rapor yollarıyla tam boru hattını çalıştırır.
     - `price-check`: `--genre`, `--hours`, `--min-polled` parametreleriyle `business_rules.recommend_indie_pricing()` üzerinden canlı fiyat önerisi sunar.
     - `saturation`: `--genre`, `--threshold`, `--since YYYY-AA-GG` parametreleriyle tür doygunluğu ve paydalı başarı analizi üretir.
     - `benchmark`: Ham CSV vs. Tam Parquet vs. Seçici Parquet okuma hızını ve RAM tüketimini ölçer.
     - `alert`: `--topic`, `--genre`, `--threshold` parametreleriyle `ntfy.sh` bildirimini tetikler ve SQLite'a loglar.
2. **Traceback Engelleme, Kötü Girdi ve Path Traversal Koruması (`src/cli.py`, `src/analytics/business_rules.py`):**
   - `main()` içinde `KeyboardInterrupt` (çıkış kodu `130`), `PermissionError`, `FileNotFoundError`, `ValueError` (çıkış kodu `2`) ve genel `Exception` (çıkış kodu `1`) katmanlarını yakalayarak kullanıcıya yalnızca anlaşılır Türkçe hata mesajı gösterdi; ham Python traceback sızıntısını tamamen engelledi.
   - `validate_safe_path()` üzerinden `..` içeren göreli yolları ve proje dizini dışındaki mutlak yolları (`C:\Windows\...`, `../...`) engelleyip path traversal saldırılarını kapattı.
   - Negatif fiyat/süre (`--hours -5`), sayısal olmayan değer (`--hours abc`), geçersiz tarih (`--since 2024-99-99`) ve olmayan dosya yollarında temiz doğrulama mesajı döndürdü.
3. **Güvenlik Denetimi ve Otomatik Test Paketi (`tests/test_pipeline.py`, `pytest.ini`):**
   - Tüm Python kaynak dosyalarında `os.system`, `eval`, `exec`, `input()` ve `subprocess(..., shell=True)` kullanımının sıfır olduğunu doğrulayan statik AST güvenlik testini ve `cleaner.py` için Zero-Loop AST testini yazdı.
   - Sentetik veri setiyle `na_values`, `.duplicated()` kopya sayımı, eksik ID/fiyat/tarih karantinası, bilinmeyen süre birimi (`"5 chapters" → NaN`), `base_price` rekonstrüksiyonu ve `len(raw) == dup + quarantine + clean` mutabakatını doğrulayan testleri oluşturdu.
   - Kötü girdi CLI senaryolarının (olmayan dosya, negatif sayı, bozuk tarih, `../` path traversal, `KeyboardInterrupt`) sıfır traceback ve beklenen çıkış kodlarıyla geçtiğini otomatize etti.

---

## 3. Test ve Doğrulama Katkıları

- `pytest -v` ile tüm birim, entegrasyon, güvenlik AST ve kötü girdi CLI testlerinin tam başarıyla geçmesini sağladı.
- `README.md` içindeki tüm CLI komutlarını gerçek ortamda çalıştırıp çıktılarını doğruladı.
