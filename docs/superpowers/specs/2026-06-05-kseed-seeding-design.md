# kseed — Kafka Seeding & Mock Data CLI — Tasarım Dokümanı

**Tarih:** 2026-06-05
**Durum:** Onaylandı (brainstorming çıktısı)
**Çalışma adı:** `kseed` (ileride çoklu protokol/görselleştirme gelince nötr bir isme — örn. `streamforge` — geçilebilir; bağlayıcı değil)

---

## 1. Problem & Vizyon

Event-driven sistemlerle (Kafka, RabbitMQ, MQTT) çalışan geliştiricilerin en büyük çilesi: kuyruktaki veriyi izlemek, lokalde test için sahte (mock) veri üretmek ve şemaları yönetmek. Mevcut UI araçları hantal, ücretli ya da docker-yoğun.

**Tespit edilen pazar boşluğu:** Tek bir hafif Go binary'sinde *hem* canlı görselleştirme *hem* schema-aware sahte veri üretimi (seeding) yapan bir araç yok. `kaskade` (Python) yalnızca consume/inceleme yapar, seeding yoktur; web UI'lar (Redpanda Console, Conduktor, AKHQ, Kafka-UI) ağır/docker-yoğun ve fake data için ayrıca Redpanda Connect config yazmayı gerektirir.

**MVP odağı:** **Seeding / Mock veri üretimi** — rakiplerde olmayan asıl ayrıştırıcı özellik. Görselleştirme ve çoklu protokol sonraki sürümlere bırakılır (mimari bunlara açık tutulur).

### Kapsam dışı (MVP) — bilinçli ertelenenler
- Canlı görselleştirme / TUI (motor arayüzden ayrı tutulur; TUI sonraki katman)
- RabbitMQ / MQTT (Sink arayüzü bunlara açık; ilk sürüm yalnız Kafka)
- İlişkisel bütünlük (topic'ler arası referans, ör. `payments.orderId → orders.id`)
- Gömülü/mock broker ve gömülü mock Schema Registry

---

## 2. Onaylanan Kararlar (Brainstorming Özeti)

| Karar | Seçim |
|---|---|
| MVP odağı | Seeding / Mock veri üretimi |
| Şema girdi formatları | Örnek JSON, JSON Schema, Protobuf (.proto), Avro (.avsc) — hepsi hedefte; JSON tabanlılar önce, Avro/Protobuf fast-follow |
| Ana arayüz | Declarative config (`seed.yaml`) + CLI; TUI sonraki katman |
| Üretim zekası | Akıllı inference (alan adı/format → gofakeit stratejisi) + alan-bazlı config override |
| Broker kaynağı | Mevcut broker'a bağlan (araç sadece producer/admin client) |
| Schema Registry | Mevcut registry'ye bağlan + şemayı otomatik register et (Confluent/Redpanda uyumlu wire format) |
| Mimari | Yaklaşım A: Ortak iç Şema Modeli (IR) üzerinden |

---

## 3. Mimari

Çekirdek sabit, kenarlar genişletilebilir. **Üç genişleme noktası** topluluk katkısını (PR) kolaylaştırır: yeni format = Parser+Encoder; yeni protokol = Sink.

### Veri akış şeması
```
örnek.json ─┐
schema.json ─┤→ [Parser] → Schema IR → [Generator (gofakeit)] → [Encoder: JSON/Avro/Proto] → [Sink] → Broker
model.proto ─┤                              ↑ config override                  ↑ Schema Registry
model.avsc ─┘
```

### Go paket yapısı
```
kseed/
├── cmd/kseed/              # main: cobra CLI girişi
├── internal/
│   ├── config/             # seed.yaml parse + validate (tek doğruluk kaynağı)
│   ├── schema/             # Schema IR — tüm formatların çevrildiği iç model
│   │   ├── ir.go           #    IR tipleri: Field{Name, Type, Format, Constraints, Children...}
│   │   └── parser.go       #    Parser arayüzü: Parse([]byte) (*IR, error)
│   ├── parsers/            # Genişleme noktası 1 — format → IR
│   │   ├── jsonsample/     #    örnek JSON'dan tip çıkarımı
│   │   ├── jsonschema/
│   │   ├── protobuf/
│   │   └── avro/
│   ├── generator/          # IR → değer üretimi (gofakeit), config override mantığı
│   │   ├── infer.go        #    alan adı/format → fake stratejisi (email, price, uuid...)
│   │   └── generate.go
│   ├── encoders/           # Genişleme noktası 2 — değer → tel formatı
│   │   ├── json/
│   │   ├── avro/           #    + Schema Registry wire format (magic byte + ID)
│   │   └── protobuf/
│   ├── registry/           # Schema Registry client (auto-register, ID cache)
│   └── sink/               # Genişleme noktası 3 — Kafka producer (ileride RabbitMQ/MQTT)
│       └── kafka/          #    franz-go: produce + admin (topic auto-create)
└── docs/
```

### Çekirdek arayüzler (gevşek bağ)
- `Parser.Parse(raw []byte) (*schema.IR, error)`
- `Encoder.Encode(value any, ir *schema.IR, schemaID int) ([]byte, error)`
- `Sink.Produce(ctx, topic string, key, value []byte) error`

Bir katkıcı RabbitMQ eklerken yalnız `Sink`'i uygular; yeni format için `Parser`+`Encoder` çifti yazar. Generator/çekirdek değişmez.

### Bağımlılıklar (hepsi pure-Go → tek statik binary, cgo yok)
- `franz-go` — Kafka client (`kgo`) + Schema Registry (`sr`) + admin
- `gofakeit` — fake data üretimi
- `cobra` — CLI
- `goccy/go-yaml` — config parse

---

## 4. Config Formatı (`seed.yaml`)

Tek doğruluk kaynağı; versiyonlanabilir, CI-dostu.

```yaml
broker:
  brokers: ["localhost:9092"]
  # auth: { sasl: {...}, tls: {...} }   # ileride
registry:
  url: "http://localhost:8081"          # opsiyonel; sadece avro/protobuf için gerekli

topics:
  - name: orders
    format: json                        # json | json-schema | protobuf | avro
    schema: ./schemas/order.json        # dosya yolu (örnek JSON ya da şema)
    create: true                        # yoksa otomatik oluştur (admin client)
    partitions: 3
    count: 1000                          # toplam mesaj sayısı (0 = sonsuz akış)
    rate: "50/s"                         # üretim hızı (boş = olabildiğince hızlı)
    key: "{{ .customerId }}"             # mesaj key'i (alan referansı, opsiyonel)

    fields:                              # alan bazlı override — akıllı tahmini ezer
      status:      { oneof: ["NEW", "PAID", "SHIPPED", "CANCELLED"] }
      amount:      { faker: price, min: 10, max: 5000 }
      currency:    { const: "TRY" }
      createdAt:   { faker: pastDate }
      items:       { count: { min: 1, max: 5 } }   # dizi uzunluğu
```

**Tasarım kararları:**
- **Akıllı varsayılan + seçici override:** `fields` opsiyonel; yazılmazsa generator alan adından tahmin eder. Sadece beğenilmeyen alan override edilir → minimum yazım.
- **Override gramerleri:** `faker:` (gofakeit stratejisi), `oneof:` (enum), `const:` (sabit), `min/max`, dizi/iç obje için `count`.
- **`count: 0` = sonsuz akış:** görselleştirme/yük testi için canlı stream; Ctrl-C ile durur.
- **Çoklu topic tek dosyada:** `kseed seed seed.yaml` hepsini çalıştırır; `--topic orders` ile filtreler.

### CLI komutları
```
kseed seed <file>              # ana komut: config'e göre üret + bas
kseed validate <file>          # broker'a basmadan config + şema doğrula (dry-run gate)
kseed seed <file> --dry-run    # üretilen örnek mesajları stdout'a yaz (broker'a basma)
kseed init                     # örnek bir seed.yaml iskeleti oluştur
```
Global flag'ler: `--seed N` (deterministik üretim), `--max-errors N`, `--topic <ad>`.

---

## 5. Veri Akışı (Çalışma Anı)

`kseed seed seed.yaml`:
1. `config.Load` → validate (broker erişilebilir mi, şema dosyaları okunur mu).
2. Her topic için:
   a. Format'a göre `parsers.X` seçilir → `Parse(şema)` → `*schema.IR`.
   b. IR + `config.fields` birleşir → generator "üretim planı".
   c. (avro/protobuf ise) `registry.Register(şema)` → `schemaID`, cache'lenir.
   d. `sink.kafka`: topic yok ve `create:true` ise admin ile oluştur.
3. Üretim döngüsü (rate limiter + count):
   ```
   for i := 0; i < count (veya sonsuz); i++ {
       value := generator.Generate(plan)         // map[string]any
       key   := keyTemplate.Render(value)        // opsiyonel
       bytes := encoder.Encode(value, IR, schemaID)
       sink.Produce(ctx, topic, key, bytes)      // franz-go async batch
       rateLimiter.Wait()
   }
   ```
4. Bitişte producer flush + özet: `✓ orders: 1000/1000 basıldı (18.3s, 54 msg/s)`.

**Eşzamanlılık:** Her topic kendi goroutine'inde (bağımsız hız/sayım). franz-go dahili batch+async yapar; biz backpressure için token-bucket `rate` limiti uygularız. Sonsuz akışta context cancel (Ctrl-C) ile temiz kapanış (kalan batch flush).

**İlerleme akışı:** Canlı ilerleme satırı (basılan sayı, anlık hız). Bu "progress event" akışı, ileride TUI'nin tüketeceği aynı kaynak — motoru arayüzden ayrı tutma kararıyla uyumlu.

---

## 6. Hata Yönetimi

İki sınıf: **setup** (fail fast) ve **runtime** (sınıflandırılmış dayanıklılık).

### Setup — fail fast, toplu rapor
```
✗ config geçersiz: topics[1].rate "50/saniye" — beklenen biçim "<sayı>/s|m|h" (örn. "50/s")
✗ schemas/order.json: alan 'amount' tipi belirsiz — örnek değer null; 'fields.amount' ile tip belirt
✗ broker localhost:9092'ye bağlanılamadı: connection refused — broker çalışıyor mu?
✗ avro formatı registry gerektirir ama 'registry.url' tanımlı değil
```
`validate` komutu tüm kontrolleri broker'a basmadan koşar (CI gate). Hatalar **toplu** raporlanır.

### Runtime — sınıflandırılmış davranış
| Hata türü | Davranış |
|---|---|
| Tek mesaj encode/generate hatası | Logla, say (`--max-errors N` eşiğine kadar), devam et |
| Geçici broker hatası (leader election, timeout) | franz-go retry + üstüne backoff |
| Kalıcı hata (auth, topic yetkisi, registry 4xx) | Hemen dur, net mesaj, exit ≠ 0 |
| Ctrl-C / context cancel | Durdur, kalan batch'i flush et, özet bas |

**Kararlar:**
- **`--max-errors` varsayılan 0** (ilk hatada dur): veri kalitesi sorunları görünür; kullanıcı bilinçli gevşetebilir.
- **Kısmi başarı şeffaf:** özet her zaman `başarılı/hedef` + hata dökümü.
- **Çıkış kodları:** `0` tam başarı, `1` config/setup hatası, `2` runtime kısmi/tam başarısızlık (CI ayrımı).

---

## 7. Test Stratejisi

TDD; arayüz-bazlı tasarım her katmanı bağımsız test edilebilir kılar.

### Birim testleri (broker/registry gerektirmez — hızlı, deterministik)
- **Parsers:** her format için "girdi şeması → beklenen IR" tablo testleri. Köşe durumlar: iç içe obje, dizi, null/belirsiz alan, enum.
- **Generator:** "IR + override → üretilen değer kuralları sağlıyor mu?" (geçerli email, `min/max` aralık, `oneof` seti, `const` sabit). gofakeit **sabit seed** ile deterministik.
- **Config:** geçerli/geçersiz `seed.yaml`; hata mesajı toplama doğruluğu.
- **Encoders:** round-trip (encode→decode aynı değer). Avro/Protobuf için wire-format byte düzeni: magic byte `0x00` + 4-byte big-endian schema ID.

### Entegrasyon testleri (gerçek broker — opsiyonel, `//go:build integration`)
- **testcontainers-go** + Redpanda: `kseed seed` → tüket → mesaj sayısı/içeriği doğrula. Avro yolu için registry'li senaryo. Normal `go test` broker istemez; CI'da ayrı job.

### Kabul/duman testi
- `kseed validate testdata/seed.yaml` ve `--dry-run` çıktısının golden-file karşılaştırması (uçtan uca, broker'sız).

**Kararlar:**
- **Deterministik seed:** "aynı config + aynı seed = aynı veri" hem test hem kullanıcı için bir **özellik** olarak sunulur (`--seed N`).
- **Broker'sız varsayılan test:** katkıcı `go test ./...` ile saniyeler içinde geri besleme alır → PR-dostu.

---

## 8. Yol Haritası (sürüm sonrası, kapsam dışı ama mimaride yer ayrıldı)
1. **TUI katmanı** — aynı motor + canlı görselleştirme/consume (Bubble Tea).
2. **Yeni Sink'ler** — RabbitMQ, MQTT (Sink arayüzü üzerinden).
3. **İlişkisel bütünlük** — topic'ler arası referanslı veri.
4. **Gömülü mock Schema Registry** — test izolasyonu (`mock://`).
