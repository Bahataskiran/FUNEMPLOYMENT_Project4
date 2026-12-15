# Veri Temizleme ve Kalite Denetim Raporu (`CLEANING_REPORT.md`)

> **Proje:** Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi  
> **Üretim Zamanı (UTC):** `2026-12-15 16:00:11 UTC`  
> **Mühendislik İlkeleri:** Sıfır Döngü (`Zero-Loop Pandas`), Okuma Sınırı Koruması (`dtype='string'` + `na_values`), Tam Kopya/Karantina Satır Mutabakatı (`len(raw) == duplicate + quarantine + clean`), Doğrulanmış `left` Merge (`indicator=True`).

## 1. Satır Mutabakatı ve Doğrulama Özeti (`assert`)

| Veri Seti / Metrik | Ham Kayıt | Kopya (`.duplicated`) | Karantina | Temiz / Tekil | Mutabakat Denklemi |
|---|---:|---:|---:|---:|:---:|
| **Steam (`games.csv`)** | 155,369 | 0 | 10,390 | 144,979 | `155,369 == 0 + 10,390 + 144,979` ✅ |
| **HLTB (`hltb_dataset.csv`)** | 166,754 | 0 | 115,083 | 51,671 | `166,754 == 0 + 115,083 + 51,671` ✅ |
| **Birleştirilmiş Ana Tablo (`games`)** | — | 0 | Toplam: 125,473 | 144,979 (78 sütun) | `app_id.is_unique` & `string` ✅ |

### Tablo Birleştirme Özeti (`merge(..., how='left', indicator=True)`)

| `_merge` Durumu | Satır Sayısı | Oran (%) | Anlamı |
|---|---:|---:|---|
| `both` | **27,469** | %18.95 | Steam oyunu HLTB bitirme süresiyle eşleşti (Indie: **20,183**, Ücretli Indie + `main_story`: **13,603**) |
| `left_only` | **117,510** | %81.05 | HLTB'de kaydı olmayan Steam oyunları — `how='left'` sayesinde **hiçbir oyun kaybolmadı** (HLTB ölçümleri `NaN` korundu) |
| **Toplam (`clean_rows`)** | **144,979** | %100.00 | `both + left_only == len(clean)` ✅ |

### Temel Veri Kalitesi, Tarih (`NaT`) & Depolama Göstergeleri

- **Tarih (`NaT`) Kontrolü:** Steam geçersiz/imkânsız tarih (`NaT`): `0` | HLTB tam gün parse edilemeyen tarih (`NaT`): `86,162` (geçerli yıl bilgisi `hltb_release_year` içinde korundu)
- **Bilinmeyen Süre Birimi Kontrolü:** Steam `0` | HLTB `0` (bilinmeyen birimler tahmin edilmez, `NaN` bırakılır)
- **Disk Boyutu Kazanımı:** Ham `games.csv` `509.65 MiB` (+ `hltb_dataset.csv` `35.32 MiB`) → `indie_games.parquet` **`19.96 MiB`** (**`%96.1`** küçülme), `indie_games.db` `122.74 MiB`
- **RAM Boyutu Kazanımı:** Ham Steam DataFrame `545.71 MiB` → Temiz Birleştirilmiş DataFrame **`100.75 MiB`** (**`%81.5`** bellek tasarrufu)
- **SQLite Tablo Satır Sayıları:** `games` (144,979), `game_genres` (417,913), `quarantine_records` (125,473), `cleaning_audit_log` (18), `alert_history` (0)

### Otomatik `assert` Doğrulama Sonuçları

| Kontrol Kuralı | Durum |
|---|:---:|
| `steam_row_accounting` | ✅ PASS |
| `hltb_row_accounting` | ✅ PASS |
| `merge_no_row_explosion` | ✅ PASS |
| `merge_indicator_exact` | ✅ PASS |
| `app_id_is_unique` | ✅ PASS |
| `app_id_is_string` | ✅ PASS |
| `quarantine_sum_exact` | ✅ PASS |

## 2. Parquet Bonusu: Okuma Hızı ve Bellek Kıyaslaması

| Okuma Modu | Disk (MiB) | Okunan Satır | Okunan Sütun | Süre (ms) | RAM (MiB) | Hızlanma | RAM Tasarrufu |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ham CSV (games.csv) | 509.65 | 155,369 | 46 | **751.9 ms** | **545.72 MiB** | 1.0x | %0.0 |
| Tam Parquet (indie_games.parquet) | 19.96 | 144,979 | 78 | **362.4 ms** | **100.65 MiB** | 2.1x | %81.6 |
| Seçici Parquet (columns + filters) | 19.96 | 7,316 | 5 | **14.0 ms** | **0.38 MiB** | 53.8x | %99.9 |

## 3. Karantina Sebepleri Dağılımı (`quarantine_records`)

| Kaynak | Adım | Karantina Sebebi (`quarantine_reason`) | Satır Sayısı |
|---|---:|---|---:|
| `steam` | Adım 3 | `steam_missing_name` | **7** |
| `steam` | Adım 3 | `steam_symbol_only_name` | **4** |
| `steam` | Adım 4 | `steam_non_game_playtest` | **8,141** |
| `steam` | Adım 4 | `steam_non_game_software_video_genre` | **1,189** |
| `steam` | Adım 4 | `steam_non_game_keyword` | **1,047** |
| `hltb` | Adım 5 | `hltb_non_game_type:dlc/expansion` | **2,728** |
| `hltb` | Adım 5 | `hltb_non_game_type:omit` | **2,587** |
| `hltb` | Adım 5 | `hltb_non_game_type:multi` | **2,249** |
| `hltb` | Adım 5 | `hltb_non_game_type:delay` | **894** |
| `hltb` | Adım 5 | `hltb_non_game_type:compil` | **691** |
| `hltb` | Adım 5 | `hltb_non_game_type:sports` | **645** |
| `hltb` | Adım 5 | `hltb_non_game_type:mod` | **516** |
| `hltb` | Adım 5 | `hltb_non_game_type:endless` | **454** |
| `hltb` | Adım 5 | `hltb_non_game_type:hack` | **404** |
| `steam` | Adım 8 | `steam_contradictory_100pct_discount_with_positive_price` | **2** |
| `hltb` | Adım 14 | `hltb_no_duration_data` | **103,297** |
| `hltb` | Adım 17 | `hltb_duplicate_title_dedup` | **618** |

## 4. 18 Adımlık Gerçek Veri Temizleme Günlüğü (`cleaning_audit_log`)

### Adım 1: Okuma Sınırı Koruması (BOM, string ID, na_values), Şema ve Kopya (Duplicate) Ayrımı (`Steam + HLTB`)

- **Problem Neydi?** hltb_dataset.csv UTF-8 BOM (\xef\xbb\xbf) içeriyor; sahte boşluklar ('-', '—', 'N/A', 'TBD', 'None') string olarak kalabiliyor; AppID/id sayısal okunduğunda tip/başta sıfır kaybı riski taşıyor ve tam/ID kopyalarının (.duplicated) ayrılması gerekiyor.
- **Neye Yol Açardı?** BOM ilk sütun adını bozar, sahte boşluklar grup ve sayısal analizleri kirletir, kopya ID'ler sayım ve birleştirmelerde çift sayım yaratır.
- **Etkilenen Gerçek Satır Sayısı:** **`322,123`** (Giriş: `322,123` → Çıkış: `322,123` | Karantina: `0`)
- **Veri Nüansı:** Steam 155,369×46 (545.7 MiB), HLTB 166,754×28 (55.7 MiB). Tam/ID kopyası: Steam=0, HLTB=0 (satır mutabakatına dahil).
- **Vektörel Kod Parçacığı:**

```python
steam = pd.read_csv(steam_path, dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES)
hltb = pd.read_csv(hltb_path, dtype={"id": "string"}, na_values=FAKE_NA_VALUES, encoding="utf-8-sig")
steam_dup_mask = steam.duplicated(keep="first") | (steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first"))
```

### Adım 2: Ağır Metin/URL Şişkinliğini Budama ve Yedek Sütunları Silme (`Steam + HLTB`)

- **Problem Neydi?** Steam'de About the game ve Screenshots gibi 9 ağır metin/URL sütunu RAM'in >%70'ini tüketiyor; HLTB'de single_player ve single_player_polled sütunları main_story ile %100 birebir kopya.
- **Neye Yol Açardı?** Disk ve RAM tüketimi gereksiz şişer, Parquet sıkıştırma kazanımı düşer ve korelasyon/özellik seçiminde tam çoklu doğrusal bağlantı (collinearity) oluşur.
- **Etkilenen Gerçek Satır Sayısı:** **`322,123`** (Giriş: `322,123` → Çıkış: `322,123` | Karantina: `0`)
- **Veri Nüansı:** Steam 46→37 sütun (RAM: 545.7→101.5 MiB); HLTB 28→26 sütun (birebir eşitlik doğrulandı: True).
- **Vektörel Kod Parçacığı:**

```python
steam = steam.drop(columns=STEAM_BLOAT_COLS, errors='ignore')
hltb = hltb.drop(columns=['single_player', 'single_player_polled'], errors='ignore')
```

### Adım 3: Eksik ID, Eksik (NaN) ve Sadece Sembol İçeren İsimleri Karantinaya Alma (`Steam + HLTB`)

- **Problem Neydi?** Eksik ID (0), eksik (NaN) oyun adı (7) ve yalnızca sembolden oluşan oyun adı ('∞', '***', '...', '.', '-' — 4 adet) bulunuyor.
- **Neye Yol Açardı?** ID'si olmayan satırlar ilişkisel veritabanında birincil anahtar ihlali yaratır; boş/sembol isimler HLTB birleştirmesinde '' anahtarı üzerinden sahte eşleşme üretir.
- **Etkilenen Gerçek Satır Sayısı:** **`11`** (Giriş: `322,123` → Çıkış: `322,112` | Karantina: `11`)
- **Veri Nüansı:** na_values sonrasında '-' gibi sahte boşluk isimler de NaN'a dönerek sembol isimlerle birlikte karantinaya güvenle ayrıldı.
- **Vektörel Kod Parçacığı:**

```python
steam['norm_name'] = steam['name'].fillna('').str.strip().str.casefold().str.replace(r'[^\w\s]', '', regex=True).str.strip()
mask_bad_key = steam['app_id'].isna() | steam['name'].isna() | (steam['norm_name'] == '')
```

### Adım 4: Steam Oyun Dışı Katalog Kayıtlarını Karantinaya Alma (`Steam`)

- **Problem Neydi?** Steam kataloğunda oyun olmayan 9,188 isim-desenli kayıt (8,141 Playtest, 656 Prologue, 263 Beta/Alpha, Demo, SDK, Server, OST, DLC) ve 1,215 saf yazılım/video ürünü (Utilities, Animation, Education vb.) karışmış.
- **Neye Yol Açardı?** Fiyat=$0 ve inceleme=0 olan binlerce Playtest ile $270-$300 fiyatlı 3D modelleme yazılımları Indie fiyat dağılımını ve tür doygunluğu paydasını ciddi biçimde bozar.
- **Etkilenen Gerçek Satır Sayısı:** **`10,377`** (Giriş: `155,358` → Çıkış: `144,981` | Karantina: `10,377`)
- **Veri Nüansı:** Steam'deki eksik Genres kayıtlarının (8,439) neredeyse tamamı (8,130) Playtest kayıtlarından kaynaklanıyordu; bunların karantinaya alınması tür kalitesini dramatik biçimde artırır.
- **Vektörel Kod Parçacığı:**

```python
mask_ng_name = steam['name'].str.contains(NON_GAME_NAME_REGEX, regex=True, na=False)
mask_only_ng_genre = genres.str.contains(NON_GAME_GENRE_REGEX) & ~genres.str.contains(GAME_GENRE_REGEX)
mask_non_game = mask_ng_name | mask_only_ng_genre
```

### Adım 5: HLTB Oyun Dışı Türleri (type != 'game') Karantinaya Alma (`HLTB`)

- **Problem Neydi?** HLTB veri setinde 11,168 satır ana oyun değil: dlc/expansion (2,728), omit (2,587), multi (2,249), delay (894), compil (691), sports (645), mod (516), endless (454), hack (404).
- **Neye Yol Açardı?** DLC, mod, derleme paket veya sonsuz/multiplayer kayıtları ana oyun isimleriyle çakışarak bitirme süresi ortalamalarını ve many-to-one birleştirmeyi bozar.
- **Etkilenen Gerçek Satır Sayısı:** **`11,168`** (Giriş: `166,754` → Çıkış: `155,586` | Karantina: `11,168`)
- **Veri Nüansı:** Eve Online, League of Legends ve RuneScape gibi 1,000+ saatlik 'multi' kayıtların büyük bölümü bu adımda temizlenerek tek oyunculu bitirme süresi analizi korunur.
- **Vektörel Kod Parçacığı:**

```python
mask_hltb_non_game = hltb['type'].str.strip().str.casefold() != 'game'
hltb = hltb.loc[~mask_hltb_non_game].copy()
```

### Adım 6: Gerçek Sıfır (0) vs. Eksik (NaN) Düzeltmesi — Metacritic ve User Score (`Steam`)

- **Problem Neydi?** Metacritic puanı olmayan 140,695 oyun ve User score'u olmayan 139,221 oyun NaN yerine 0 olarak kodlanmış.
- **Neye Yol Açardı?** 0 değerleri eksik veri yerine gerçek puan gibi işlenirse ortalama Metacritic puanı ~74 yerine ~2.1 çıkar ve korelasyon analizleri tamamen çöker.
- **Etkilenen Gerçek Satır Sayısı:** **`140,695`** (Giriş: `144,981` → Çıkış: `144,981` | Karantina: `0`)
- **Veri Nüansı:** Eksik ölçümlere asla fillna(0) yapılmaz; Metacritic yalnızca oyunların %2.8'inde (4,292) dolu olduğu için dashboard ana kalite ekseninde Steam inceleme oranı kullanılır.
- **Vektörel Kod Parçacığı:**

```python
steam['metacritic_score'] = pd.to_numeric(steam['metacritic_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)
steam['user_score'] = pd.to_numeric(steam['user_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)
```

### Adım 7: Steam Oynama Süresi Birim Dönüşümü (Regex+.map Dakika→Saat), Sıfır→NaN ve Bot Bayrağı (`Steam`)

- **Problem Neydi?** Steam oynama süreleri dakika cinsinden ve 120,393 oyunda eksik veri 0 olarak kodlanmış (100+ incelemeli 4,695 oyun dahil). Ayrıca >1,000 saatlik 29 bot/idle uç değeri (maks. 57,159 saat) var.
- **Neye Yol Açardı?** HLTB (saat) ile Steam (dakika) kıyaslandığında 60x birim hatası oluşur; 0'lar medyanı sıfıra çekerken 57,159 saatlik bot kayıtları ortalamayı aşırı şişirir.
- **Etkilenen Gerçek Satır Sayısı:** **`120,422`** (Giriş: `144,981` → Çıkış: `144,981` | Karantina: `0`)
- **Veri Nüansı:** Bilinmeyen birimli kayıtlar tahmin edilmez, NaN bırakılır (Steam bilinmeyen birim: 0). Eksik süreler NaN korunur; outlier bayrağı Median vs Mean kıyaslamasını şeffaf kılar.
- **Vektörel Kod Parçacığı:**

```python
parts = raw_s.str.extract(r'^\s*(-?\d+(?:\.\d+)?)\s*([A-Za-z]+)?\s*$')
hours = pd.to_numeric(parts[0]) * parts[1].str.casefold().map(DURATION_UNIT_TO_HOURS)
steam['steam_median_playtime_hours'] = hours.mask(hours <= 0.0, np.nan)
```

### Adım 8: Fiyat Regex+.map Ayrıştırma, Hatalı Fiyat/İndirim Karantinası ve Liste Fiyatı Rekonstrüksiyonu (`Steam`)

- **Problem Neydi?** Discount vs Discount percent arasında 2,223 çelişki, 2 adet %100 indirimli ama pozitif fiyatlı hata, 0 kurtarılamayan fiyat ve Initial price'ı eksik indirimli 37,961 kayıt var.
- **Neye Yol Açardı?** Eksik fiyata fillna(0) basmak veya indirimli anlık fiyatı ($1.49 @ %95 indirim) liste fiyatı saymak fiyat–süre analizlerini sistematik olarak aşağı saptırır.
- **Etkilenen Gerçek Satır Sayısı:** **`40,186`** (Giriş: `144,981` → Çıkış: `144,979` | Karantina: `2`)
- **Veri Nüansı:** Eksik/bozuk fiyata 0 basılmadı (karantinaya alındı); 37,961 oyunun liste fiyatı geri kazanıldı; 15,900 gerçek F2P ve 4,796 F2P etiketsiz $0 oyun ayrıştırıldı.
- **Vektörel Kod Parçacığı:**

```python
price_num, mask_invalid = parse_price_vectorized(steam['price'])
reconstructed = np.round(price_num / (1.0 - effective_discount / 100.0), 2)
steam['base_price'] = np.where(init_price.notna() & (init_price >= price_num), init_price, np.where(reconstructed_mask, reconstructed, price_num))
```

### Adım 9: Aşırı / Troll Fiyat Aykırı Değerlerini İşaretleme (base_price > $100) (`Steam`)

- **Problem Neydi?** Katalogda liste fiyatı $100 üzerinde 364 kayıt var ($999.99 'Congratulations On Your Purchase', $999.98 'The Leverage Game' vb.).
- **Neye Yol Açardı?** Hexbin/Scatter eksenlerini ve fiyat bandı ortalamalarını birkaç troll/kurumsal kayıt yüzünden aşırı genişletip görsel okunabilirliği bozar.
- **Etkilenen Gerçek Satır Sayısı:** **`364`** (Giriş: `144,979` → Çıkış: `144,979` | Karantina: `0`)
- **Veri Nüansı:** Satırlar silinmeden is_price_outlier bayrağı eklendi; standart indie fiyat analizinde ($0–$60) temiz odak korunurken tam katalog muhasebesi bozulmaz.
- **Vektörel Kod Parçacığı:**

```python
steam['is_price_outlier'] = steam['base_price'] > 100.0
```

### Adım 10: Çıkış Tarihi Doğrulaması (NaT Karantinası), HLTB '0000-00-00'/'-00' ve Precision Düzeltmesi (`Steam + HLTB`)

- **Problem Neydi?** Steam tarihleri string ('Aug 1, 2023'; geçersiz/NaT: 0); HLTB'de ise 15,566 satırda '0000-00-00', '-00' eksik ay/gün veya aralık dışı (<1970 / >2026) yıl var (toplam HLTB NaT: 86,162) ve release_precision hepsinde yanlış biçimde 'day' yazıyor.
- **Neye Yol Açardı?** Aylık zaman serisi (resample('ME')) çalışmaz, HLTB çıkış yılı eşleştirme kontrolü 0 yılı üzerinden sapar ve sahte 'day' hassasiyeti analisti yanıltır.
- **Etkilenen Gerçek Satır Sayısı:** **`160,545`** (Giriş: `300,565` → Çıkış: `300,565` | Karantina: `0`)
- **Veri Nüansı:** Steam NaT/imkânsız tarih karantinası: 0 (gerçek veride 0, 1997–2026); HLTB'de geçerli yıl korunup yalnızca geçersiz ay/gün maskelenerek çıkış yılı kıyaslaması korundu.
- **Vektörel Kod Parçacığı:**

```python
steam_rd = pd.to_datetime(steam['release_date'], format='mixed', errors='coerce')
hltb['hltb_release_date'] = pd.to_datetime(h_rd_raw.mask(bad_dy_mask, pd.NA), format='%Y-%m-%d', errors='coerce')
hltb['hltb_release_precision'] = np.where(bad_yr, 'unknown', np.where(bad_mo, 'year', np.where(bad_dy, 'month', 'day')))
```

### Adım 11: Estimated Owners Metin Aralığını Sayısal Sütunlara Ayrıştırma (`Steam`)

- **Problem Neydi?** Estimated owners sütunu sayısal değil ('0 - 20000', '20000 - 50000' gibi 15 metin aralığı) ve 36,121 kayıtta '0 - 0' değerinde.
- **Neye Yol Açardı?** Sahiplik tahminleri üzerinden filtreleme, sıralama, gelir/pazar büyüklüğü kestirimi veya korelasyon yapılamaz.
- **Etkilenen Gerçek Satır Sayısı:** **`144,979`** (Giriş: `144,979` → Çıkış: `144,979` | Karantina: `0`)
- **Veri Nüansı:** SteamSpy aralıkları üst/alt sınır ve orta nokta (owners_mid) olarak sayısallaştırıldı; orijinal estimated_owners kategorik özet için korundu.
- **Vektörel Kod Parçacığı:**

```python
owners_parts = steam['estimated_owners'].fillna('0 - 0').str.split(' - ', n=1, expand=True)
steam['owners_min'] = pd.to_numeric(owners_parts[0], errors='coerce').fillna(0).astype('int64')
steam['owners_max'] = pd.to_numeric(owners_parts[1], errors='coerce').fillna(0).astype('int64')
steam['owners_mid'] = (steam['owners_min'] + steam['owners_max']) / 2.0
```

### Adım 12: İç İçe Python Listesi Dil Sütunlarını Temizleme ve Öznitelik Türetme (`Steam`)

- **Problem Neydi?** Supported languages ve Full audio languages tüm satırlarda Python liste stringi ('[...]'), 7 kayıtta bozuk BBCode/HTML kaçışları ([b][/b], \r\n, &amp;lt;strong...) içeriyor.
- **Neye Yol Açardı?** Liste dizeleri doğrudan analiz edilemez, dil sayısı hesaplanamaz ve HTML/BBCode kalıntıları dil etiketlerini parçalar.
- **Etkilenen Gerçek Satır Sayısı:** **`144,979`** (Giriş: `144,979` → Çıkış: `144,979` | Karantina: `0`)
- **Veri Nüansı:** Ham liste stringleri kaldırılıp language_count, audio_language_count, has_english ve has_turkish (Türkçe destekli: 16,551 oyun) üretildi.
- **Vektörel Kod Parçacığı:**

```python
sup_clean = sup_lang.str.replace(r'\[/?b\]', '', regex=True).str.replace(r'[\r\n]', ' ', regex=True)
steam['language_count'] = np.where(sup_clean == '[]', 0, sup_clean.str.findall(r"'[^']+'|\"[^\"]+\"").str.len())
steam['has_turkish'] = sup_clean.str.contains('Turkish', case=False, regex=False)
```

### Adım 13: HTML Entity, Marka Sembolü (™®©), Boşluk ve Büyük-Küçük Harf Standardizasyonu (`Steam + HLTB`)

- **Problem Neydi?** Steam Name'de 1,036 ™®© sembolü ve HTML entity'leri; Developers/Publishers sütunlarında virgül-boşluk (4,698) ve büyük-küçük harf çakışmaları; HLTB platform'da 'PlayStation 2' vs 'Playstation 2' tutarsızlığı mevcut.
- **Neye Yol Açardı?** Aynı geliştirici/platform grup toplamlarında bölünür, HTML entity'li ve ™ sembollü oyun adları HLTB eşleşmesini kaçırır.
- **Etkilenen Gerçek Satır Sayısı:** **`5,983`** (Giriş: `300,565` → Çıkış: `300,565` | Karantina: `0`)
- **Veri Nüansı:** Toplam 5,983 metin hücresi vektörel olarak kanonikleştirildi (Steam isim: 1,210, geliştirici/yayıncı: 1,940, HLTB metin: 2,833).
- **Vektörel Kod Parçacığı:**

```python
vc = series.value_counts()
canon_map = vc.index.to_series().groupby(vc.index.str.casefold()).first()
series = series.str.casefold().map(canon_map)
```

### Adım 14: HLTB Birim Dönüşümü (Regex+.map), Sıfır/Çelişki Temizliği ve Süresiz Kayıt Karantinası (`HLTB`)

- **Problem Neydi?** HLTB'de 20 adet 0.0 saatlik imkânsız süre, 0 bilinmeyen birim, 501 satırda süre varken eksik polled, 308 mantıksal sıralama çelişkisi ve 103,297 tamamen süresiz satır var.
- **Neye Yol Açardı?** Süresiz HLTB kabuk satırları dedup sırasında dolu satırların önüne geçebilir; bilinmeyen birimlere varsayım yapmak ve 0 saatlik değerler dolar/saat oranını bozar.
- **Etkilenen Gerçek Satır Sayısı:** **`104,126`** (Giriş: `155,586` → Çıkış: `52,289` | Karantina: `103,297`)
- **Veri Nüansı:** Eksik polled değerleri yapay sayıyla doldurulmadı (NaN korundu + hltb_polled_missing bayrağı); bilinmeyen birimler NaN bırakılıp karantinaya yönlendirildi.
- **Vektörel Kod Parçacığı:**

```python
ms_h, unk_ms = parse_duration_to_hours_vectorized(hltb['main_story'], default_unit='hours')
hltb[DUR_COLS] = hltb[DUR_COLS].mask(hltb[DUR_COLS] <= 0, np.nan)
mask_all_dur_nan = hltb[DUR_COLS].isna().all(axis=1)
```

### Adım 15: HLTB Aşırı Uç Süreler (MMO/Idle) ve Örneklem Güvenilirlik Katmanı (`HLTB`)

- **Problem Neydi?** HLTB'de 149 oyun aşırı uzun MMO/Idle aykırı değerine (main_story > 200h veya completionist > 500h, maks. 15,754h) ve 13,273 oyun yalnızca 1 oyluk (polled == 1) düşük güvenilirliğe sahip.
- **Neye Yol Açardı?** Tek kullanıcının girdiği gürültülü süreler ve binlerce saatlik idle oyunları fiyat–süre regresyonunu ve ortalama oynanış süresini şiddetle saptırır.
- **Etkilenen Gerçek Satır Sayısı:** **`13,422`** (Giriş: `52,289` → Çıkış: `52,289` | Karantina: `0`)
- **Veri Nüansı:** Kayıtlar silinmek yerine bayraklanarak Dashboard'da kullanıcının polled >= 3 / >= 5 filtresi ve Median vs Mean kıyaslaması yapabilmesi sağlandı.
- **Vektörel Kod Parçacığı:**

```python
hltb['is_endless_or_mmo_outlier'] = ((hltb['main_story'] > 200.0) | (hltb['completionist'] > 500.0)).fillna(False)
hltb['hltb_confidence_tier'] = np.select([ms_pol >= 5, ms_pol >= 2, ms_pol == 1, has_ms & ms_pol.isna()], ['high (5+)', 'medium (2-4)', 'low (1)', 'unverified (polled NaN)'], default='no_main_story')
```

### Adım 16: Steam İçi Aynı İsimli Çoklu Sürüm/AppID Yönetimi (`Steam`)

- **Problem Neydi?** Steam'de aynı normalize oyun adına sahip 2,407 ek AppID kaydı bulunuyor (ör. Shadow of the Tomb Raider: Definitive Edition 20 farklı AppID ile).
- **Neye Yol Açardı?** Farklı geliştiricilerin aynı adlı oyunları korunsa da çoklu sürüm/bölge AppID'leri tür doygunluğu ve başarı oranı analizinde aynı oyunu birden fazla kez sayabilir.
- **Etkilenen Gerçek Satır Sayısı:** **`2,407`** (Giriş: `144,979` → Çıkış: `144,979` | Karantina: `0`)
- **Veri Nüansı:** Her benzersiz AppID korunarak (app_id.is_unique) en yüksek incelemeli sürüm is_canonical_edition=True işaretlendi.
- **Vektörel Kod Parçacığı:**

```python
steam['duplicate_title_count'] = steam.groupby('norm_name')['app_id'].transform('count')
steam = steam.sort_values(['norm_name', 'total_reviews', 'base_price', 'app_id'], ascending=[True, False, False, True])
steam['is_canonical_edition'] = ~steam.duplicated(subset=['norm_name'], keep='first')
```

### Adım 17: HLTB Tekilleştirme (Karantinalı) ve Doğrulanmış Left Merge (indicator=True) (`Steam + HLTB`)

- **Problem Neydi?** HLTB'de aynı normalize ada sahip 618 çoklu platform/sürüm kaydı bulunuyor; tekilleştirme yapılmadan birleştirildiğinde Steam tarafında +3,649 yapay satır patlaması oluşuyor.
- **Neye Yol Açardı?** Satır çoğalması gelir/oyun sayımlarını bozar; inner join kullanılırsa HLTB'de olmayan 117,000+ Steam oyunu kaybolarak tür doygunluğu analizi çöker.
- **Etkilenen Gerçek Satır Sayısı:** **`28,087`** (Giriş: `197,268` → Çıkış: `144,979` | Karantina: `618`)
- **Veri Nüansı:** Left join sonucu: both = 27,469 (%18.95), left_only = 117,510 (%81.05). Eşleşmeyen hiçbir Steam oyunu kaybolmadı.
- **Vektörel Kod Parçacığı:**

```python
hltb = hltb.sort_values(['norm_name', '_is_pc', '_has_ms', '_all_pol', '_ms_pol'], ascending=[True, False, False, False, False])
hltb_unique = hltb.drop_duplicates(subset=['norm_name'], keep='first')
merged = steam.merge(hltb_unique, on='norm_name', how='left', indicator=True, validate='many_to_one')
```

### Adım 18: Nullable Boolean (uses_ai), Analitik Metrikler, Tip Optimizasyonu ve Satır Mutabakatı Assert (`Merged`)

- **Problem Neydi?** uses_ai sütununda 341 adet NaN yüzünden object tipi oluşuyor; inceleme oranları, Indie/Hit bayrakları ve dolar/saat verimliliği eksik; geniş int64/float64 tipleri Parquet/RAM boyutunu büyütüyor.
- **Neye Yol Açardı?** Object boolean sütunlar Parquet yazımında ve filtrelemede hata/yavaşlama yaratır; satır mutabakatı doğrulanmazsa sessiz veri kaybı fark edilmez.
- **Etkilenen Gerçek Satır Sayısı:** **`144,979`** (Giriş: `144,979` → Çıkış: `144,979` | Karantina: `0`)
- **Veri Nüansı:** Temiz tablo bellek kullanımı 545.7 MiB → 100.8 MiB'ye düştü; 106,199 Indie oyun ve 3,305 başarılı Indie hit oyun etiketlendi.
- **Vektörel Kod Parçacığı:**

```python
merged['uses_ai'] = merged['uses_ai'].astype('boolean')
merged['positive_ratio'] = np.where(merged['total_reviews'] > 0, pos / merged['total_reviews'] * 100.0, np.nan)
assert raw_steam_count == steam_duplicate_count + len(steam_quarantine_df) + len(merged)
assert merged['app_id'].is_unique and pd.api.types.is_string_dtype(merged['app_id'])
```
