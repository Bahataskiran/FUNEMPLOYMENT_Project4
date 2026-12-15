# Katkı Raporu — Yunus Çerkezoğlu

- **Ad Soyad:** Yunus Çerkezoğlu
- **Öğrenci Numarası:** `2409011003`
- **GitHub Kullanıcı Adı:** `yunuscerkezoglu`
- **Proje Rolü:** Streamlit Web Dashboard, İstatistiksel Görselleştirme, Pipeline Web Sayfası ve Raporlama/Dokümantasyon Sorumlusu

---

## 1. Sorumlu Olduğu Modüller ve Dosyalar

- `app.py` — 4 sekmeli + Tek Sayfa Pipeline Akışı modlu Streamlit Web Uygulaması ve 5 karar grafiği
- `src/pipeline/report_gen.py` — 18 adımlık otomatik `CLEANING_REPORT.md` rapor üreticisi
- `CLEANING_REPORT.md` — Gerçek sayılar, `assert` mutabakatı, merge dağılımı ve kod parçacıklarıyla tam temizlik raporu
- `README.md`, `requirements.txt`, `.gitignore` — Proje dokümantasyonu, birebir dosya ağacı, kurulum ve repo hijyeni

---

## 2. Teknik Katkılar ve Uygulanan İşlemler

1. **Pipeline Web Sayfası Bonusu ve 4 Sekmeli Mimari (`app.py`):**
   - Tek bir Streamlit uygulamasında **4 sekmeli görünüm** (*Ham Veri*, *Temizleme & Karantina*, *Veritabanı & Parquet*, *Geliştirici Karar Dashboard'u*) ile üst çubuktaki **"📜 Tek Sayfa Pipeline Akışı"** anahtarını (4 aşamayı tek kesintisiz sayfada art arda gösteren sunum modu) birleştirdi.
   - **Sekme 1 (Ham Veri):** `games.csv` ve `hltb_dataset.csv` önizlemeleri, dosya boyutları, RAM şişkinliği grafiği ve tespit edilen kirlilik kartları.
   - **Sekme 2 (Temizleme & Karantina):** 7 `assert` doğrulama rozeti, `both`/`left_only` merge özeti, 18 adımlık `cleaning_audit_log` tablosu, karantina sebepleri dağılım grafiği ve kaynak/sebep/isim filtreli karantina gezgini.
   - **Sekme 3 (Veritabanı & Parquet):** 5 SQLite tablosu inceleyici, `file:...?mode=ro` + anahtar kelime korumalı salt-okunur SQL sorgu alanı ve canlı **CSV vs. Tam Parquet vs. Seçici Parquet** hız/RAM benchmark paneli.
2. **İstatistiksel Doğruluk Odaklı 5 Karar Grafiği ve Dinamik Veri Hikâyeleri (`app.py`):**
   - **Grafik 1 — Paydalı Tür Doygunluğu:** `>= 1000` inceleme ve `>= %80` olumlu kriteriyle her çubukta paydalı `%X.XX (hit/toplam)` etiketi.
   - **Grafik 2 — 2 Panelli Yanılgı Kıyaslaması:** Mutlak hit sayısı vs. 100 oyun başına normalize başarı şansı.
   - **Grafik 3 — Fiyat vs. Oynanış Süresi (`Hexbin` vs. `Scatter`):** 13,000+ ücretli Indie oyunda `overplotting` sorununu aşan `matplotlib` `hexbin(gridsize=20, mincnt=1)` yoğunluk haritası + `Scatter` ve `Yan Yana` geçişi.
   - **Grafik 4 — Vaat Edilen (HLTB) vs. Gerçek (Steam) Süre (`Median` vs. `Mean`):** Fiyat bandına göre medyan/ortalama kıyaslaması ve aykırı değer kutucuğu + fiyat/inceleme/sahiplik Medyan vs. Ortalama KPI şeridi.
   - **Grafik 5 — Kesintisiz Aylık Trend (`resample("ME")`):** Hiç oyun çıkmayan ayları gizlemeden `0` gösteren zaman serisi.
   - Her grafiğin altına seçili filtrenin güncel verisinden otomatik hesaplanan **💡 Veri Hikâyesi & Geliştirici Kararı** kutuları, **Akıllı Fiyat Önerici** (`business_rules.py`) ve canlı **`ntfy.sh` Alarm Paneli** (`notifier.py`) eklendi.
3. **Otomatik Temizlik Raporu ve Repo Dokümantasyonu (`src/pipeline/report_gen.py`, `CLEANING_REPORT.md`, `README.md`, `.gitignore`):**
   - `generate_cleaning_report()` ile 18 adımın tamamını (**Problem Neydi? → Neye Yol Açardı? → Vektörel Kod Parçacığı → Etkilenen Gerçek Satır Sayısı → Veri Nüansı**), satır mutabakatı tablosunu ve Parquet benchmark sonuçlarını otomatik üreten şablonu yazdı.
   - `README.md` içinde repodaki her bir dosya ve klasörü eksiksiz belgeledi; `.gitignore` ile önbellek, ham büyük dosyalar ve yerel sunum notlarını temiz yönetti.

---

## 3. Test ve Doğrulama Katkıları

- Streamlit `AppTest` ile hem **4 Sekmeli Mod** hem **Tek Sayfa Pipeline Modu** üzerinde sıfır hata ve sıfır uyarı (`exceptions: 0`) doğrulaması yaptı.
- `CLEANING_REPORT.md` çıktısının tüm zorunlu başlıkları ve güncel satır sayılarını içerdiğini `test_processed_artifacts_exist_and_assertions_pass` testiyle doğruladı.
