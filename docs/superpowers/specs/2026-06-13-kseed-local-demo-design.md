# kseed — Lokal Redpanda Smoke-Test Script'i — Tasarım Dokümanı

**Tarih:** 2026-06-13
**Durum:** Onaylandı (brainstorming çıktısı)
**İlgili:** `internal/runner/integration_test.go` (testcontainers + Redpanda, `//go:build integration`) — otomatik test; bu doküman ELLE çalıştırılan, etkileşimli bir lokal demo/smoke-test betiği tanımlar.

---

## 1. Problem & Amaç

Geliştirici, projenin lokalde uçtan uca çalıştığını tek komutla görmek istiyor: Docker'da Kafka'yı ayağa kaldır, sahte veri üret, gerçekten yazıldığını mesajları geri okuyarak kanıtla, sonra temizle. Üretim/auth yapılandırmasına dokunmadan — tamamen lokal test amaçlı.

**Hedef:** `scripts/local-demo.sh` adlı tek bir bash betiği. Çalıştırıldığında Redpanda'yı (Kafka-API uyumlu, tek container) Docker'da başlatır, kaynaktan derlenmiş `kseed` ile JSON seed eder, üretilen mesajların ilk birkaçını `rpk` ile geri okuyup gösterir ve container'ı politikaya göre temizler.

### Kapsam dışı (bilinçli ertelenenler)
- Auth/TLS/SASL demosu (gerçek sunucu yapılandırması ayrı tasarımda zaten ele alındı).
- Avro/Protobuf + Schema Registry demosu (yalnız JSON smoke-test).
- Çoklu topic, docker-compose, Confluent/Apache Kafka image'ları.
- CI entegrasyonu (Docker'lı test zaten ayrı CI job'unda koşuyor).

---

## 2. Onaylanan Kararlar (Brainstorming Özeti)

| Karar | Seçim |
|---|---|
| Biçim | Tek bash script: `scripts/local-demo.sh` |
| Kafka dağıtımı | Redpanda (tek container, Kafka-API uyumlu, `rpk` dahili) |
| Test kapsamı | Seed + geri-oku doğrulaması; varsayılan format JSON |
| Etkileşim | Varsayılanlı birkaç soru (Enter ile geçilir) + `-y` ile sorusuz |
| Yaşam döngüsü | Sonda temizle/bırak sorusu; `--keep` / `--rm` bayrakları; `trap` ile hata/iptal temizliği |
| `kseed` binary | Kaynaktan derle (`go build`) — güncel kodu test etmek için |
| Geri okuma yöntemi | `docker exec <container> rpk topic consume` (ekstra bağımlılık yok) |

---

## 3. Mimari & Akış

Betik sıralı adımlardan oluşur; her adım net bir görev üstlenir ve başarısızlıkta anlamlı mesajla durur (`set -euo pipefail`).

```
[ön kontrol] -> [derle] -> [kullanıcı soruları] -> [Redpanda başlat] -> [hazır bekle]
   -> [seed.yaml + örnek şema üret] -> [kseed seed] -> [rpk ile geri oku] -> [doğrula] -> [temizle]
```

### Adımlar

1. **Ön kontroller**
   - `docker` komutu var mı (`command -v docker`); `docker info` ile daemon çalışıyor mu. Yoksa net hata + exit 1.
   - `go` komutu var mı (binary'yi derlemek için).

2. **Binary'yi derle**
   - `go build -o "$tmpdir/kseed" ./cmd/kseed` (repo kökünden). Güncel kaynağı test eder. Hata → exit.

3. **Kullanıcı soruları** (her birinin varsayılanı var; `-y` verildiyse sorulmaz, varsayılan kullanılır)
   - Topic adı — varsayılan `orders`
   - Mesaj sayısı — varsayılan `1000`
   - Kafka portu (host) — varsayılan `9092`
   - Okuma fonksiyonu: `read -r -p "Topic name [orders]: " ans; topic="${ans:-orders}"` deseni.

4. **Redpanda'yı başlat**
   - İsim çakışması: `kseed-local-redpanda` adlı container zaten varsa uyar ve kullanıcıya kaldırmayı öner (veya `--rm`/`-y` ile otomatik kaldır).
   - Komut:
     ```
     docker run -d --name kseed-local-redpanda \
       -p "${port}:9092" \
       redpandadata/redpanda:latest \
       redpanda start --mode dev-container --smp 1 \
       --kafka-addr PLAINTEXT://0.0.0.0:9092 \
       --advertise-kafka-addr PLAINTEXT://localhost:9092
     ```
   - Image yoksa Docker otomatik çeker (kullanıcı "indir" beklentisi karşılanır).

5. **Hazır olmasını bekle**
   - Zaman aşımlı poll (ör. ~60sn, 2sn aralık): `docker exec kseed-local-redpanda rpk cluster health` çıktısı sağlıklı olana dek. Zaman aşımında hata + container loglarından kısa kuyruk göster + temizlik.

6. **seed.yaml + örnek şema üret** (`mktemp -d` çalışma dizininde)
   - `order.json` (örnek JSON şema girdisi), ör.:
     ```json
     {"id": 1, "customerId": "c-1", "amount": 100.0, "currency": "TRY", "status": "NEW", "createdAt": "2024-01-01T00:00:00Z"}
     ```
   - `seed.yaml`:
     ```yaml
     broker:
       brokers: ["localhost:<port>"]
     topics:
       - name: <topic>
         format: json
         schema: <tmpdir>/order.json
         create: true
         partitions: 1
         count: <count>
         key: "{{ .customerId }}"
         fields:
           status:   { oneof: ["NEW", "PAID", "SHIPPED"] }
           amount:   { faker: price, min: 10, max: 5000 }
           currency: { const: "TRY" }
     ```

7. **Seed çalıştır**
   - `"$tmpdir/kseed" seed "$tmpdir/seed.yaml"` → `✓ <topic>: N/N produced` çıktısını gösterir. Hata → exit (trap temizler).

8. **Geri oku & doğrula**
   - `docker exec kseed-local-redpanda rpk topic consume "<topic>" -n 5 -o start` → ilk birkaç üretilmiş mesajı ekrana basar.
   - Doğrulama: seed exit 0 idiyse VE consume en az 1 mesaj döndürdüyse → `✅ Local test passed`. Aksi halde `❌ ...` + exit ≠ 0.

9. **Temizlik**
   - Varsayılan: "Stop and remove the Redpanda container? [Y/n]" sorar.
   - `--keep`: container'ı bırakır, nasıl elle kaldırılacağını yazar (`docker rm -f kseed-local-redpanda`).
   - `--rm` veya `-y`: sorusuz durdurup kaldırır.
   - Geçici dizin (`$tmpdir`) her durumda silinir.

---

## 4. Bayraklar (CLI arayüzü)

| Bayrak | Etki |
|---|---|
| `-y`, `--yes` | Soru sorma; tüm varsayılanları kullan; sonda container'ı temizle. |
| `--keep` | Test sonunda container'ı çalışır bırak. |
| `--rm` | Test sonunda sormadan container'ı kaldır. |
| `-h`, `--help` | Kullanım metnini yazıp çıkar. |

`--keep` ile `--rm`/`-y` çelişirse: açık `--keep` önceliklidir (kullanıcı bırakmak istemiştir).

---

## 5. Hata Yönetimi

- `set -euo pipefail` betiğin başında.
- Tek bir `cleanup()` fonksiyonu: politikaya göre container'ı durdurup kaldırır ve `$tmpdir`'i siler. `trap cleanup EXIT INT TERM` ile her çıkışta (başarı, hata, Ctrl+C) çağrılır. `cleanup` idempotent olur (zaten yoksa hata vermez).
- Her dış komut (docker run, rpk, kseed, go build) başarısızlıkta kullanıcıya hangi adımda patladığını söyleyen bir mesaj üretir.
- Container adı çakışması ve port doluluğu için anlaşılır uyarılar.

---

## 6. Test / Doğrulama

- **Statik:** `shellcheck scripts/local-demo.sh` temiz geçmeli (CI'da değil, geliştirici makinesinde / opsiyonel pre-commit).
- **Davranışsal:** Betiği bir kez elle çalıştırıp `✅ Local test passed` görmek; `--keep` ile bırakıp `rpk` ile kurcalamak; `-y` ile sorusuz akışı doğrulamak; Ctrl+C ile yarıda kesip container'ın temizlendiğini görmek.
- Betik birim testi yok (Docker bağımlı); değer elle çalıştırmadadır.

---

## 7. Dokümantasyon

`README.md`'ye kısa bir "Local demo (Docker)" bölümü:
```bash
./scripts/local-demo.sh        # interactive
./scripts/local-demo.sh -y     # no prompts, auto cleanup
./scripts/local-demo.sh --keep # leave Redpanda running to poke at with rpk
```
Docker'ın kurulu ve çalışır olması ön koşulu belirtilir.

---

## 8. Notlar & Bağımlılıklar

- Yeni Go bağımlılığı yok; betik yalnızca `docker`, `go` (derleme) ve container içindeki `rpk`'ya dayanır.
- Redpanda `dev-container` modu tek-node, plaintext, kimlik doğrulamasız — lokal smoke-test için doğru profil.
- Betik repo kökünden çalıştırıldığı varsayılır (`./cmd/kseed` görece yolu); başında `cd "$(dirname "$0")/.."` ile kök dizine geçilerek bu garanti altına alınır.
