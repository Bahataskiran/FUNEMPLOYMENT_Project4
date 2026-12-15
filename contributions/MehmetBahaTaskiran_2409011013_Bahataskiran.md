# Katkı Raporu — Mehmet Baha Taşkıran

- **Ad Soyad:** Mehmet Baha Taşkıran
- **Öğrenci Numarası:** `2409011013`
- **GitHub Kullanıcı Adı:** `Bahataskiran`
- **Proje Rolü:** HLTB Temizleme, Karantina Mutabakatı, `many_to_one` Birleştirme ve Seçici Parquet Katmanı Sorumlusu

---

## 1. Sorumlu Olduğu Modüller ve Dosyalar

- `src/pipeline/cleaner.py` — Adım 5, 10, 14, 15, 17 ve 18 (HLTB temizlik hattı, birim dönüşümü, tekilleştirme, `left` merge ve 7 `assert` satır mutabakatı)
- `src/analytics/parquet_reader.py` — PyArrow seçici okuma fonksiyonları (`columns` + `filters` predicate pushdown) ve CSV vs. Parquet performans benchmark aracı

---

## 2. Teknik Katkılar ve Uygulanan İşlemler

1. **HLTB Encoding, Oyun Dışı Tür Karantinası ve Bozuk Tarih Düzeltmesi (Adım 1, 5, 10):**
   - `hltb_dataset.csv` dosyasındaki UTF-8 BOM (`\xef\xbb\xbf`) problemini `encoding="utf-8-sig"` ile giderdi ve `single_player` / `single_player_polled` sütunlarının `main_story` ile `%100` birebir kopya olduğunu doğrulayıp temizledi.
   - `type != 'game'` olan `11,168` satırı (`dlc/expansion`, `omit`, `multi`, `delay`, `compil`, `sports`, `mod`, `endless`, `hack`) sebep koduyla karantinaya aktardı.
   - HLTB'deki `'0000-00-00'`, `'-00'` eksik ay/gün ve `<1970 / >2026` tarih kirliliklerini (`15,566` bozuk satır, `86,162` tam-gün `NaT`) maskeleyip yanıltıcı `'day'` etiketini gerçek `hltb_release_precision` (`day` / `month` / `year` / `unknown`) sütunuyla değiştirdi; Steam'de kurtarılamayan `NaT` tarihleri için karantina kapısı ekledi.
2. **Regex + `.map()` Süre Birim Dönüşümü, Sıralama Çelişkileri ve Örneklem Güvenilirliği (Adım 14–15):**
   - `parse_duration_to_hours_vectorized()` ve `DURATION_UNIT_TO_HOURS` sözlüğünü yazarak `"12½ Hours"`, `"30 Mins"`, `"45 sec"`, `"2 Days"` gibi metinleri vektörel olarak saate çevirdi; bilinmeyen birimleri (`"5 chapters"`) tahmin etmeden `NaN` bırakıp `hltb_unknown_duration_unit` karantinasına yönlendirdi.
   - `0.0` saatlik `20` hücreyi `NaN` yaptı, `308` satırdaki mantıksal sıralama ihlalini (`main_story > main_plus_sides > completionist`) monotonik olarak düzeltti, `501` eksik `polled` hücresini yapay sayıyla doldurmadan `NaN` korudu (`hltb_polled_missing`) ve hiçbir süre verisi taşımayan `103,297` boş HLTB kabuğunu `hltb_no_duration_data` ile karantinaya aldı.
   - `149` MMO/Idle aykırı değerini (`is_endless_or_mmo_outlier`) ve `13,273` tek oylu kaydı `hltb_confidence_tier` ile katmanladı.
3. **HLTB Tekilleştirme, `indicator=True` Merge ve 7 `assert` Satır Mutabakatı (Adım 17–18):**
   - HLTB'deki çoklu platform/sürüm tekrarlarını (`PC` platform + `main_story` varlığı + en yüksek `all_styles_polled` önceliğiyle) tekilleştirip elenen `618` kaydı `hltb_duplicate_title_dedup` ile karantinaya aktardı; böylece `+3,649` satırlık merge patlamasını sıfıra indirdi.
   - `steam.merge(hltb_unique, on="norm_name", how="left", indicator=True, validate="many_to_one")` birleştirmesinde `both = 27,469 (%18.95)` ve `left_only = 117,510 (%81.05)` dağılımını kayıt altına aldı.
   - Nullable `boolean` (`uses_ai`), `float32`/`int32` tip daraltmaları ve 7 `assert` kontrolünü (`raw == dup + quarantine + clean`, `app_id.is_unique`, `is_string_dtype`, `both + left_only == len(clean)`) uyguladı.
4. **Parquet Bonusu — Ayrı Seçici Okuma Scripti (`src/analytics/parquet_reader.py`):**
   - Her grafik için yalnızca gereken sütun ve satırları `pd.read_parquet(path, engine="pyarrow", columns=[...], filters=[...])` ile okuyan 7 fonksiyon geliştirdi (`get_filter_options`, `read_genre_saturation`, `read_price_vs_playtime`, `read_promised_vs_actual_playtime`, `read_monthly_release_trend`, `read_genre_alert_metrics`, `read_indie_distribution_stats`).
   - `benchmark_csv_vs_parquet()` ile `509.65 MiB` ham CSV (`729.8 ms`, `545.72 MiB` RAM) karşısında Seçici Parquet'in **`13.3 ms` (54.8x hızlı)** ve **`0.38 MiB` RAM (%99.9 tasarruf)** sağladığını ölçtü ve bağımsız `argparse` CLI çalıştırmasını ekledi.

---

## 3. Test ve Doğrulama Katkıları

- `tests/test_pipeline.py` içinde `test_regex_map_price_and_duration_parsers_preserve_unknown_as_nan` ve `test_parquet_app_id_string_and_selective_readers` testlerini doğruladı.
- `python src/analytics/parquet_reader.py` komutunun bağımsız betik olarak hem geçerli hem hatalı/proje dışı yollarla hatasız çalıştığını test etti.
