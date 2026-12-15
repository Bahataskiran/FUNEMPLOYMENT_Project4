# Katkı Raporu — Mehmet Ali Saray

- **Ad Soyad:** Mehmet Ali Saray
- **Öğrenci Numarası:** `2509011054`
- **GitHub Kullanıcı Adı:** `MehmetAliS480`
- **Proje Rolü:** Veri Okuma Sınırı, Steam Temizleme Pipeline'ı ve Boru Hattı Orkestrasyonu Sorumlusu

---

## 1. Sorumlu Olduğu Modüller ve Dosyalar

- `src/pipeline/cleaner.py` — Adım 1–4, 6–9, 11–13 ve 16 (Steam veri temizleme hattı, fiyat rekonstrüksiyonu, metin kanonikleştirme)
- `src/pipeline/run_pipeline.py` — Uçtan uca temizleme → depolama → benchmark → rapor orkestratörü (`argparse` + güvenli hata yönetimi)

---

## 2. Teknik Katkılar ve Uygulanan İşlemler

1. **Okuma Sınırı Koruması ve Kopya Ayrımı (Adım 1):**
   - `pd.read_csv(..., dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES, keep_default_na=True)` ile `AppID` sütununu dosya okuma sınırında `string` olarak kilitleyip baştaki sıfır/tip kaybını engelledi.
   - `"-", "—", "N/A", "TBD", "TBA", "None"` gibi sahte boşlukları okuma anında `NaN` yaptı (Steam'de 3 gizli sahte-isimli satır bu sayede yakalandı).
   - `.duplicated(keep="first")` ve `.duplicated(subset=["app_id"], keep="first")` ile tam satır ve aynı ID tekrarlarını vektörel olarak izole etti.
2. **Ağır Metin/URL Şişkinliğini Budama & Oyun Dışı Steam Karantinası (Adım 2–4):**
   - `STEAM_BLOAT_COLS` (`About the game`, `Screenshots`, `Movies`, `Header image`, `Reviews` vb. 9 sütun) düşürülerek Steam RAM kullanımını `545.7 MiB → 101.5 MiB` seviyesine indirdi.
   - Eksik ID (`steam_missing_id`), eksik/sembol-sadece isim (`steam_missing_name`: 7, `steam_symbol_only_name`: 4) ve oyun dışı katalog kayıtlarını (`Playtest`: 8,141; `Prologue`/Demo/SDK/OST/DLC: 1,047; saf yazılım/video türü: 1,189 — toplam `10,388` satır) silmeden `_build_quarantine_frame()` ile karantinaya aktardı.
3. **Gerçek Sıfır (`0`) vs. Eksik (`NaN`) ve Liste Fiyatı Rekonstrüksiyonu (Adım 6–9):**
   - `Metacritic score == 0` (`140,695` oyun), `User score == 0` (`139,221` oyun) ve `Median/Average playtime forever == 0` (`120,393` oyun) kodlamalarını `.mask(..., np.nan)` ile `NaN`'a dönüştürdü; Steam dakikalarını saate çevirdi ve `> 1,000 saat` bot/idle aykırılıklarını (`29` oyun) bayrakladı.
   - `parse_price_vectorized()` fonksiyonunu regex (`.str.extract`) + `.map()` ile geliştirerek kurtarılamayan fiyatları `0` ile doldurmak yerine karantinaya aldı; `%100` indirimli ama pozitif fiyatlı `2` mantıksal çelişkiyi karantinaya ayırdı ve `Initial price`'ı boş olan `37,961` indirimli oyunun gerçek liste fiyatını (`base_price = round(price / (1 - d/100), 2)`) vektörel olarak geri kazandı.
   - `base_price > 100.0` (`364` troll/kurumsal kayıt) için `is_price_outlier` bayrağını ve `pd.cut()` ile 8 segmentli `price_band` sütununu oluşturdu.
4. **Sahiplik Aralıkları, Dil Listeleri, Metin Kanonikleştirme ve Çoklu Sürüm Yönetimi (Adım 11–13, 16):**
   - `Estimated owners` metin aralıklarını `.str.split(" - ", expand=True)` ile `owners_min`, `owners_max`, `owners_mid` sütunlarına dönüştürdü.
   - `Supported languages` ve `Full audio languages` Python liste stringlerindeki BBCode/HTML kaçışlarını temizleyip `language_count`, `audio_language_count`, `has_english`, `has_turkish` (`16,551` oyun) özniteliklerini türetti.
   - `_decode_html_entities_series()` ve `_canonicalize_case_vectorized()` (`value_counts()` + `groupby(casefold).first()` + `.map()`) ile `™®©`, HTML entity, boşluk ve geliştirici/yayıncı büyük-küçük harf çakışmalarını sıfır döngüyle çözdü.
   - Aynı normalize ada sahip çoklu Steam `AppID` kayıtlarında (`2,407` ek sürüm) en yüksek incelemeli sürümü `is_canonical_edition = True` işaretledi.
5. **Orkestrasyon (`src/pipeline/run_pipeline.py`):**
   - `argparse` parametreli boru hattı çalıştırıcısını `validate_safe_path()` ve `KeyboardInterrupt` yakalama korumalarıyla yapılandırdı.

---

## 3. Test ve Doğrulama Katkıları

- `tests/test_pipeline.py` içindeki `parse_price_vectorized` test senaryoları (`$14.99`, `Free`, `-5.00`, `TBA`), `base_price` rekonstrüksiyon doğrulaması (`$5.00 @ %50 → $10.00`), önde sıfırlı `AppID` (`"001234"`) koruması ve `na_values` (`"N/A"`, `"TBD"`, `"—"`) testlerinin doğrulanmasına katkı sağladı.
- `cleaner.py` içinde sıfır `for` döngüsü / sıfır `iterrows()` / sıfır `.apply()` kuralının AST testiyle (`test_zero_loop_static_ast_check_on_cleaner`) geçmesini sağladı.
