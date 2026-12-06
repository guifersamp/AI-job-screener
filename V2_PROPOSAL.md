# Jobot v2 — Proposta (multi-fonte, HTTP puro)

> Documento de proposta. Nenhum código da v2 existe ainda — este README é o ponto de partida para o repositório/pasta nova, separado do monorepo atual (`jobot`, Go).

## Por que uma v2

A v1 funciona bem, mas tem uma fonte só (LinkedIn Guest API). O objetivo da v2 é expandir a captura para mais fontes de vagas, mantendo a mesma restrição de design que já vale pro LinkedIn na v1: **sem bot, sem Selenium, só HTTP requests**.

Fontes avaliadas e decisão (ver histórico da investigação):

| Fonte | Tipo de acesso | Filtro server-side | Bloqueio (WAF/Cloudflare) | Decisão |
|---|---|---|---|---|
| LinkedIn Guest API | endpoint não-oficial, sem key | `keywords`, `geoId`, `f_TPR` | Não (já validado na v1) | Manter |
| Jobicy | API pública, sem key | `tag`, `geo`, `count` | Não | Incluir |
| Adzuna | API pública, requer `app_id`/`app_key` (grátis) | `what`, `where`, país no path | Não | Incluir |
| Arbeitnow | API pública, sem key | Nenhum (ignora `tags`/`remote`/`search`) | Não | Descartado — sem filtro real, foco geográfico em Europa |
| Jooble | API oficial, requer key | `keywords`, `location` | **Sim** — endpoint real (`jooble.org/api/{key}`) responde com challenge JS do Cloudflare mesmo sem key válida | Descartado por ora — risco de bloqueio igual ao que motivou abandonar o Google dork; revisar só se houver necessidade real de testar com key registrada |

Site-de-vagas via dork do Google (abordagem do `example.py` da v1 antiga) está fora: Google bloqueia scraping sem navegador de forma muito mais agressiva que as APIs acima.

## O que a v1 já resolve bem (herdar o padrão)

A v1 (`jobot`, Go, monorepo com `go.work`) separa captura e triagem em dois serviços deployados de forma independente:

- **`services/function`** — Cloud Function Gen2, HTTP (Echo), endpoint `POST /trigger`. Faz a captura (hoje só LinkedIn Guest API), com deduplicação na persistência inicial em Postgres. Job entra com status `PENDENTE`.
- **`services/worker`** — Cloud Run Job, batch. Lê os `PENDENTE`, enriquece (hoje: página de detalhe do LinkedIn), chama uma LLM (`POST /v1/chat/completions`, formato OpenAI-compatible) para triagem estruturada, notifica um webhook do Discord com embed colorido por decisão, e atualiza o status para `PROCESSADO` ou `ERRO`.
- Contrato de saída da LLM: `decisao` (`APROVADO`/`REJEITADO`), `compatibilidade`, `justificativa`, `titulo_vaga`, `empresa`, `status_processamento`.
- Deploy isolado por serviço (`deploy/function.cloudbuild.yaml`, `deploy/worker.cloudbuild.yaml`), segredos via Secret Manager (`DATABASE_URL`, `LLM_API_KEY`, `DISCORD_WEBHOOK_URL`).

Esse desenho — **captura separada de triagem**, status como contrato entre as duas etapas, LLM e notificação agnósticas à fonte da vaga — é o que a v2 deve manter. A mudança é só na captura: de "um scraper" para "N collectors".

## O que muda na v2

### Collectors plugáveis

Cada fonte (LinkedIn, Jobicy, Adzuna, e futuras) implementa um **collector** com a mesma interface, que devolve vagas já normalizadas para um schema comum — a etapa de persistência, triagem (LLM) e notificação não sabem de qual fonte a vaga veio.

```
type RawJob struct {
    SourceName   string // "linkedin" | "jobicy" | "adzuna"
    ExternalID   string // id nativo da fonte — chave de dedupe por fonte
    Title        string
    Company      string
    Location     string
    DescriptionHTML string
    ApplyURL     string
    PostedAt     *time.Time
}

type Collector interface {
    Name() string
    Search(ctx context.Context, terms []string) ([]RawJob, error)
}
```

### ID e reconstrução de URL — diferença importante entre fontes

Hoje a v1 guarda **só o ID numérico** do LinkedIn ([scraper.go:27](services/function/internal/jobs/scraper.go#L27)) e o worker reconstrói as duas URLs que precisa a partir de templates fixos ([processor.go:19](services/worker/internal/jobs/processor.go#L19), [processor.go:269](services/worker/internal/jobs/processor.go#L269)):

- Detalhe: `.../jobPosting/{id}`
- Aplicação: `.../jobs/view/{id}`

Isso só é possível porque o ID do LinkedIn é puramente numérico e os templates são fixos. **Jobicy e Adzuna não têm esse comportamento**:

- **Jobicy**: `id` é numérico, mas a URL real (`url`) inclui um slug textual (`.../167713-forward-deployed-engineer-17`) que não é derivável do ID. Precisa persistir `url` como veio.
- **Adzuna**: `id` é uma string opaca e `redirect_url` é um link de tracking do próprio Adzuna, sem relação nenhuma com o `id`. Também precisa persistir a URL completa.

Consequência pro `RawJob`: `ApplyURL` não é opcional/derivável para essas duas fontes — tem que vir preenchido pelo collector no momento da captura, e a tabela de persistência precisa de uma coluna pra isso (hoje a v1 não guarda URL nenhuma, só reconstrói em runtime).

Efeito colateral positivo: como Jobicy já devolve a descrição completa (`jobDescription`) e Adzuna devolve uma descrição truncada já na busca, **nenhuma das duas precisa da etapa de "fetch de detalhe por ID"** que hoje só existe no worker do LinkedIn (`fetchJobDetails`, [processor.go:183](services/worker/internal/jobs/processor.go#L183)). Pra essas fontes, a captura já entrega tudo que o worker precisa pra chamar a LLM — o enriquecimento via segunda chamada HTTP fica restrito ao LinkedIn.

### Impacto na separação captura/worker

O worker **não é eliminado** pelas novas fontes — ele continua sendo o único lugar que chama a LLM, notifica o Discord e decide o status final. Isso tem que ficar centralizado: se cada collector chamasse a LLM por conta própria, a lógica de retry/jitter/schema de revisão (hoje só existe uma vez, no worker) seria duplicada por fonte.

O que muda é a necessidade da etapa de **enriquecimento**. Hoje, 100% dos jobs pendentes passam por `fetchJobDetails` ([processor.go:183](services/worker/internal/jobs/processor.go#L183)) antes da LLM, porque a captura do LinkedIn só salva o ID — o `INSERT` de captura ([store.go:82-85](services/function/internal/jobs/store.go#L82-L85)) não grava título/empresa/descrição/link, só `id_vaga` e `termo_busca`; esses campos só são preenchidos depois, no `UPDATE` de `MarkJobProcessed` ([store.go:217-244](services/worker/internal/jobs/store.go#L217-L244)). Jobicy e Adzuna já entregam título, empresa, descrição e link na própria captura, então pra elas o worker pula o enriquecimento e vai direto pra LLM.

Isso exige duas mudanças de schema/dado, não de fronteira de serviço:

1. **O `INSERT` da captura precisa aceitar campos opcionais já populados** (`titulo_vaga`, `empresa`, `link_aplicacao`, `descricao`) quando a fonte os fornece, em vez de só `id_vaga`/`termo_busca` como hoje.
2. **A chave primária precisa virar composta `(fonte, id_vaga)`**. Hoje `id_vaga TEXT PRIMARY KEY` ([store.go:52](services/function/internal/jobs/store.go#L52)) assume ID globalmente único — válido só com uma fonte. Com várias fontes, nada garante que um ID do Jobicy não colida textualmente com um ID da Adzuna ou do LinkedIn.

O worker passa a ramificar por `fonte`: se `linkedin`, roda `fetchJobDetails` como hoje; caso contrário, usa os campos já persistidos na captura e vai direto pra revisão via LLM.

### Deduplicação entre fontes

A v1 deduplica só dentro da mesma fonte (`ExternalID` do LinkedIn). Na v2, a mesma vaga pode aparecer em mais de uma fonte (ex: uma empresa que posta no Greenhouse e isso é indexado pela Jobicy, e a mesma vaga aparece via Adzuna). Proposta mínima: manter o dedupe primário por `(source, external_id)` como hoje, e tratar duplicata entre fontes como um problema de UX para depois (não bloquear o v2 nisso) — ex. um índice secundário por hash de `(empresa normalizada + título normalizado)` pode sinalizar "possível duplicata" sem precisar resolver fusão de registros já na primeira versão.

### Novidade de infraestrutura

- Segredos novos: `ADZUNA_APP_ID`, `ADZUNA_APP_KEY` (Jobicy não exige key).
- Rate limit a respeitar por fonte (Adzuna e Jobicy têm limites de free tier — a confirmar o número exato no cadastro).

## Contratos de JSON testados

### Jobicy

Sem autenticação. Endpoint legado `https://jobicy.com/api/v2/remote-jobs` ainda funciona mas aponta para migração; endpoint atual recomendado: `https://jobicy.com/api/jobs`.

Exemplo real (`GET /api/jobs?count=1&tag=python&geo=brazil`):

```json
{
  "apiVersion": "2.4.1",
  "documentationUrl": "https://jobi.cy/apidocs",
  "unifiedEndpoint": "https://jobicy.com/api/jobs",
  "jobCount": 1,
  "lastUpdate": "2026-12-06T08:33:48+00:00",
  "nextCursor": "AwAAAABrFZ...",
  "hasMore": true,
  "appliedFilters": { "count": 1, "geo": "brazil", "tag": "python" },
  "jobs": [
    {
      "id": 167713,
      "url": "https://jobicy.com/jobs/167713-forward-deployed-engineer-17",
      "jobSlug": "167713-forward-deployed-engineer-17",
      "jobTitle": "Forward Deployed Engineer",
      "companySlug": "databricks",
      "companyName": "Databricks",
      "companyLogo": "https://jobicy.com/data/.../logo.jpg",
      "jobIndustry": ["Software Engineering"],
      "jobType": ["Full-Time"],
      "jobTypeSlugs": ["full-time"],
      "jobLevelSlugs": ["senior"],
      "jobLevel": "Senior",
      "jobGeo": "Brazil",
      "jobExcerpt": "CSQ128R152 About the Team ...",
      "jobDescription": "<p>CSQ128R152</p><p><strong>About the Team</strong></p>..."
    }
  ]
}
```

Paginação é via cursor (`nextCursor` / `hasMore`), não `page`. Filtros confirmados funcionando de verdade (server-side): `tag`, `geo`, `count`.

Mapeamento pra `RawJob`: `id`→`ExternalID`, `jobTitle`→`Title`, `companyName`→`Company`, `jobGeo`→`Location`, `jobDescription`→`DescriptionHTML`, `url`→`ApplyURL`.

### Adzuna

Requer `app_id` e `app_key` (grátis, via cadastro em developer.adzuna.com). Country code no path (`br`, `us`, entre ~18 suportados). Resposta confirmada via documentação oficial (não foi possível testar com key real):

```json
{
  "__CLASS__": "Adzuna::API::Response::JobSearchResults",
  "results": [
    {
      "id": "123456",
      "title": "Python Developer",
      "description": "Snippet truncado da descrição...",
      "created": "2026-12-01T10:00:00Z",
      "redirect_url": "https://www.adzuna.com.br/land/ad/123456",
      "contract_type": "permanent",
      "contract_time": "full_time",
      "salary_min": 5000,
      "salary_max": 9000,
      "salary_is_predicted": "0",
      "latitude": -23.55,
      "longitude": -46.63,
      "company": { "display_name": "Empresa X" },
      "category": { "label": "IT Jobs", "tag": "it-jobs" },
      "location": { "display_name": "São Paulo, SP", "area": ["Brazil", "São Paulo"] }
    }
  ]
}
```

Importante: `description` vem **truncada** (a própria doc da Adzuna avisa que só retorna um snippet, não a descrição completa) — a triagem via LLM vai operar com menos contexto que tem hoje com LinkedIn (que busca a página de detalhe inteira). Avaliar se isso é aceitável ou se vale a pena seguir o `redirect_url` pra tentar mais contexto (o que reintroduziria scraping de página, fora do escopo "API pura").

Mapeamento pra `RawJob`: `id`→`ExternalID`, `title`→`Title`, `company.display_name`→`Company`, `location.display_name`→`Location`, `description`→`DescriptionHTML`, `redirect_url`→`ApplyURL`.

## Arquitetura proposta

```
                 ┌─────────────┐   ┌─────────────┐   ┌─────────────┐
                 │  LinkedIn   │   │   Jobicy    │   │   Adzuna    │
                 │  collector  │   │  collector  │   │  collector  │
                 └──────┬──────┘   └──────┬──────┘   └──────┬──────┘
                        │  RawJob normalizado (comum às 3 fontes)
                        ▼
                 ┌─────────────────────────────┐
                 │   captura (equivalente ao    │
                 │   services/function da v1)   │
                 │   dedupe por (source, ext_id)│
                 └───────────────┬───────────────┘
                                 ▼
                           Postgres (status PENDENTE)
                                 ▼
                 ┌─────────────────────────────┐
                 │   worker (igual à v1)         │
                 │   LLM screening + Discord     │
                 └───────────────┬───────────────┘
                                 ▼
                     status PROCESSADO / ERRO
```

## Fora de escopo (v2, primeira fase)

- Jooble (bloqueio Cloudflare não resolvido) e Arbeitnow (sem filtro server-side).
- Resolução de duplicatas entre fontes diferentes (fica como sinalização, não merge).
- Descrição completa via Adzuna (ficaria truncada por ora).
- Qualquer scraping de HTML/DOM — toda fonte tem que expor JSON via request simples.

## Próximos passos

1. Criar o repositório/pasta nova (fora do monorepo atual).
2. Validar limites reais de rate limit do free tier de Adzuna e Jobicy (exige cadastro).
3. Implementar os três collectors atrás da interface `Collector`.
4. Reaproveitar o contrato de triagem LLM + notificação Discord da v1 sem alterações.
