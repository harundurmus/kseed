# kseed — MVP Yayın Hazırlığı — Tasarım Dokümanı

**Tarih:** 2026-06-13
**Durum:** Onaylandı (brainstorming çıktısı)
**Önceki tasarım:** `docs/superpowers/specs/2026-06-05-kseed-seeding-design.md` (MVP — 8 milestone, tamamlandı)

---

## 1. Problem & Hedef

MVP seeding motoru (30 task / 8 milestone) tamamlandı ve testler yeşil. Ancak araç şu an yalnızca **plaintext, kimlik doğrulamasız** broker'larla çalışıyor; herhangi bir bulut/prod broker (Confluent Cloud, AWS MSK, kendi yönettiğiniz güvenli Kafka) ile kullanılamıyor. Ayrıca CI ve kullanıcıya dönük dokümantasyon yok.

**Bu turun hedefi:** kseed'i gerçek dünyada kullanılabilir ve yayınlanabilir hale getirmek — kimlik doğrulama, otomatik test/lint (CI) ve dokümantasyon.

### Kapsam (bu tur)
1. Broker + Registry kimlik doğrulama: TLS, SASL/PLAIN, SASL/SCRAM-SHA-256, SASL/SCRAM-SHA-512, Registry HTTP Basic + Bearer token.
2. `${ENV_VAR}` ile sır (şifre/token) çözümleme.
3. CI (GitHub Actions): build + unit test + lint ana job; Docker gerektiren entegrasyon testleri ayrı job.
4. README / kullanıcıya dönük dokümantasyon.

### Kapsam dışı (bilinçli ertelenenler)
- GoReleaser / çoklu-platform release binary'leri
- Yeni sink'ler (RabbitMQ, MQTT)
- TUI / canlı görselleştirme
- Topic'ler arası ilişkisel bütünlük
- Gömülü mock Schema Registry
- SASL/OAUTHBEARER, SASL/AWS-MSK-IAM (gerekirse sonraki tur)

---

## 2. Onaylanan Kararlar (Brainstorming Özeti)

| Karar | Seçim |
|---|---|
| Bu turun odağı | MVP'yi yayına hazırla (auth + CI + docs) |
| Auth mekanizmaları | TLS, SASL/PLAIN, SASL/SCRAM-256/512, Registry basic/token (hepsi) |
| Sır yönetimi | `${ENV_VAR}` referansı; config yükleme anında çözülür, diske yazılmaz |
| CI kapsamı | Unit + lint ana job; entegrasyon (Docker) ayrı job |
| Release artefaktı | Bu turda yok (`go install` ile kurulum) |

---

## 3. Config Şema Genişlemesi

`internal/config/config.go` içindeki `Broker` ve `Registry` tipleri genişletilir. **Tüm yeni alanlar opsiyoneldir** → mevcut plaintext config'ler değişiklik olmadan çalışmaya devam eder (geriye uyumlu).

```yaml
broker:
  brokers: [localhost:9092]
  tls:                          # opsiyonel blok; yoksa düz TCP
    enabled: true
    caFile: /path/ca.pem        # opsiyonel; sunucu sertifikasını doğrulamak için
    certFile: /path/client.pem  # mTLS için — certFile ve keyFile birlikte verilir
    keyFile: /path/client.key
    insecureSkipVerify: false   # true ise sunucu sertifikası doğrulanmaz (dikkat)
  sasl:                         # opsiyonel blok; yoksa kimlik doğrulamasız
    mechanism: plain            # plain | scram-sha-256 | scram-sha-512
    username: ${KAFKA_USER}
    password: ${KAFKA_PASSWORD}

registry:
  url: https://schema-registry.example.com
  tls: { ... }                  # broker ile birebir aynı TLS bloğu
  auth:                         # opsiyonel; basic VEYA token (ikisi bir arada olamaz)
    username: ${SR_USER}        # basic auth
    password: ${SR_PASSWORD}
    token: ${SR_TOKEN}          # bearer token (username/password ile birlikte kullanılamaz)
```

### Yeni Go tipleri
```go
type Broker struct {
    Brokers []string   `yaml:"brokers"`
    TLS     *TLSConfig `yaml:"tls"`
    SASL    *SASLConfig `yaml:"sasl"`
}

type Registry struct {
    URL  string         `yaml:"url"`
    TLS  *TLSConfig     `yaml:"tls"`
    Auth *RegistryAuth  `yaml:"auth"`
}

type TLSConfig struct {
    Enabled            bool   `yaml:"enabled"`
    CAFile             string `yaml:"caFile"`
    CertFile           string `yaml:"certFile"`
    KeyFile            string `yaml:"keyFile"`
    InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
}

type SASLConfig struct {
    Mechanism string `yaml:"mechanism"` // plain | scram-sha-256 | scram-sha-512
    Username  string `yaml:"username"`
    Password  string `yaml:"password"`
}

type RegistryAuth struct {
    Username string `yaml:"username"`
    Password string `yaml:"password"`
    Token    string `yaml:"token"`
}
```

---

## 4. Env-Ref Çözümleme

`config.Load()` içinde YAML unmarshal sonrası tüm string alanlarda `${VAR}` deseni `os.Getenv(VAR)` ile değiştirilir.

- Yalnızca `${VAR}` sözdizimi desteklenir (`$VAR` değil) — yanlışlıkla genişlemeyi önlemek için.
- `${VAR}` referansı verilip ortam değişkeni tanımsızsa **net bir hata** döndürülür (sessizce boş değere düşmez).
- Çözümleme tüm config string'lerine uygulanır; pratik kullanım auth alanlarıdır ama sınırlandırmaya gerek yok.
- Uygulama: reflection ile string alanları gez, veya net olması için ilgili alanlarda açık `expand(s string) (string, error)` çağrısı. Tercih: küçük, test edilebilir `expandEnv` fonksiyonu + config struct'ı üzerinde gezinme.

---

## 5. Paylaşılan Auth Yardımcı Paketi (`internal/authconf` — yeni)

TLS ve SASL kurulumunu hem sink hem registry kullandığından, mantık tek bir test edilebilir pakette toplanır.

- `BuildTLSConfig(cfg *config.TLSConfig) (*tls.Config, error)` — CA dosyasını yükler (RootCAs), cert+key verilmişse client sertifikası ekler (mTLS), `InsecureSkipVerify` ayarını uygular. `cfg == nil` veya `!Enabled` → `nil, nil`.
- `BuildSASLMechanism(cfg *config.SASLConfig) (sasl.Mechanism, error)` — mekanizma adına göre `plain.Auth{...}.AsMechanism()` veya `scram.Auth{...}.AsSha256Mechanism()/AsSha512Mechanism()` döndürür. `cfg == nil` → `nil, nil`.

Bu paket gerçek broker olmadan birim test edilebilir: TLS config'in beklenen alanlarla kurulduğu, SASL mekanizma adının doğru tipe eşlendiği test edilir. CA/cert yükleme için testdata'da geçici test sertifikaları üretilir.

---

## 6. Sink & Registry Kablolaması

### Kafka sink (`internal/sink/kafka/kafka.go`)
İmza `New(brokers []string, tls *config.TLSConfig, sasl *config.SASLConfig)` (veya tek bir `authcfg` struct) olarak değişir. Kurulum:
```go
opts := []kgo.Opt{kgo.SeedBrokers(brokers...)}
if tc, err := authconf.BuildTLSConfig(tls); err != nil { return nil, err } else if tc != nil {
    opts = append(opts, kgo.DialTLSConfig(tc))
}
if m, err := authconf.BuildSASLMechanism(sasl); err != nil { return nil, err } else if m != nil {
    opts = append(opts, kgo.SASL(m))
}
```

### Registry (`internal/registry/registry.go`)
İmza `New(url string, tls *config.TLSConfig, auth *config.RegistryAuth)` olarak değişir. `sr.DialTLSConfig`, `sr.BasicAuth(user, pass)` veya `sr.BearerToken(token)` opsiyonları eklenir.

### Seed komutu (`internal/cli/seed.go`)
`kafka.New(...)` ve `registry.New(...)` çağrıları yeni imzalara göre güncellenir; config'in auth blokları geçirilir.

---

## 7. Validation Genişlemesi (`internal/config/validate.go`)

`validate` komutu broker'a bağlanmadan auth config tutarlılığını denetler. Tüm hatalar toplanarak raporlanır (mevcut desen korunur):

- `sasl.mechanism` izinli değerlerden biri mi (`plain`, `scram-sha-256`, `scram-sha-512`).
- SASL bloğu varsa `username` ve `password` zorunlu.
- Registry `auth`'ta basic (username/password) ile `token` aynı anda verilmiş mi → çelişki hatası.
- TLS'te `certFile` ve `keyFile` ikisi birlikte verilmeli (biri eksikse hata).
- Referans verilen `${VAR}` ortam değişkenleri tanımlı mı (eksikse hata) — bu zaten `Load` aşamasında yakalanır; `validate` aynı yolu kullanır.

---

## 8. CI (GitHub Actions)

### `.github/workflows/ci.yml`
İki job:

**test** (her push/PR):
- `actions/setup-go` (go 1.25.x)
- `go build ./...`
- `go test ./...` (entegrasyon hariç — aşağıdaki build tag sayesinde)
- `golangci-lint run`

**integration** (Docker'lı ubuntu runner):
- `go test -tags=integration ./internal/runner/...` (testcontainers + Redpanda)

### Build tag ayrımı
`internal/runner/integration_test.go` dosyasına `//go:build integration` etiketi eklenir. Böylece:
- Normal `go test ./...` (test job) entegrasyon testini **atlar** → hızlı, Docker'sız.
- Integration job `-tags=integration` ile yalnızca entegrasyon testini koşar.

### `.golangci.yml`
Makul bir varsayılan linter seti (gofmt, govet, staticcheck, errcheck, ineffassign, unused). Mevcut kodu kırmayacak şekilde yapılandırılır.

---

## 9. README

Kullanıcıya dönük tek dosya. İçerik:
- **Ne işe yarar** — bir paragraf.
- **Kurulum** — `go install github.com/harundurmus/kseed/cmd/kseed@latest`.
- **Hızlı başlangıç** — `kseed init` → `seed.yaml` düzenle → `kseed validate seed.yaml` → `kseed seed seed.yaml`.
- **Komutlar** — `init`, `validate`, `seed` (ve bayrakları: `--seed`, `--dry-run`, `--max-errors`).
- **`seed.yaml` referansı** — tüm alanlar; broker/registry auth blokları dahil.
- **Sırlar** — `${ENV_VAR}` kullanımı, örnek `export KAFKA_PASSWORD=...`.
- **Desteklenen şema formatları** — örnek JSON, JSON Schema, Avro, Protobuf.
- **Exit kodları** — mevcut semantik.

---

## 10. Test Stratejisi (TDD)

- **config:** env-expansion (var/yok/eksik), auth validation kuralları, yeni alanların unmarshal'ı — testler önce yazılır.
- **authconf:** `BuildTLSConfig` (CA yükleme, mTLS cert+key, insecure flag), `BuildSASLMechanism` (her mekanizma → doğru tip, geçersiz mekanizma → hata). Test sertifikaları testdata'da.
- **sink/registry:** Gerçek broker olmadan; opsiyon-üretici mantık `authconf` üzerinden test edildiğinden, sink/registry yalnızca doğru kabloladığı kadar test edilir (mümkünse).
- **Entegrasyon:** Mevcut plaintext testcontainers/Redpanda testi korunur; build tag ile ayrılır.

---

## 11. Notlar & Bağımlılıklar

- Git remote henüz tanımlı değil. CI workflow'u commit'lenir; gerçekten çalışması için GitHub remote'una push gerekir (bu turun dışında, manuel adım).
- Yeni doğrudan bağımlılıklar: `github.com/twmb/franz-go/pkg/sasl/plain`, `.../sasl/scram` (franz-go v1.21.2 ile zaten mevcut). `golangci-lint` CI içinde action olarak gelir, go.mod'a eklenmez.
- Geriye uyumluluk: auth blokları opsiyonel olduğundan mevcut `seed.yaml` dosyaları ve tüm mevcut testler değişmeden geçer.
